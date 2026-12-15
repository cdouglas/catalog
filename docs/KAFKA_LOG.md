# The Kafka log

## Summary

On the stream log (`fileio.catalog.log` `kafka`) the catalog's records go to one Kafka partition,
and its checkpoint to one catalog object on a store with conditional writes. Writers produce their
records blind, so no writer ever races for the end: replay judges each intention where it lands,
as on the Azure log ([AZURE_LOG.md](AZURE_LOG.md)). The catalog object changes only when a
checkpoint replaces it (a CAS), so on S3 Standard the store's CAS rate bounds compaction alone.

To the runtime the log is a `SharedLog` ([LOG.md](LOG.md)) of blind appends and separate
checkpoints that reads by position. The commit loop's branch for unconditional appends,
`compact()` for separate checkpoints, and tail reads are the runtime's. This document is what is
particular to Kafka: offsets as positions, a catalog object that holds only the newest
checkpoint, which bounds read time and nothing else, a trim that deletes nothing unless asked,
and the client and topic settings.

| Capability | Value | Why |
|---|---|---|
| `append` | yes | a produce |
| `conditionalAppend` | no | Kafka has no produce conditioned on the end offset |
| `fusedReplace` | no | records and checkpoint live in different systems |
| `separateCheckpoints` | yes | the catalog object |
| `maxRecordBytes` | the topic's `max.message.bytes`, as described when the log reads or creates it, at most the one the client creates topics with (its producer's `max.request.size`), less a batch's overhead (512 B) | records are never fragmented (K8) |
| `positionalReads` | yes | a fetch from an offset returns the records after it |

## Objects

**The partition.** Partition 0 of a topic of its own, `<topic prefix><log id>` (K1). It holds every
record of the log after the first checkpoint: intentions, GC records, PageOuts. Each Kafka record's
value is one log.proto `LogRecord`; it has no key and no headers.

**The catalog object** (`<warehouse>/catalog`, as every catalog's) is an `AtomicFileLog` object in
format 5 (K2):

1. the checkpoint frame: the runtime's `LogCheckpoint`, opaque to the log;
2. `checkpoint_through`: the offset after the last record the checkpoint covers (K4);
3. `stream`: the topic's name and its topic id (the partition is always 0), restated by every
   checkpoint.

It is never appended to. Its creator creates it, and each checkpoint replaces it if its tail is
unchanged. A client that opens another kind of log refuses format 5, and a Kafka log refuses
formats 3 and 4, as format 3 and 4 refuse each other.

**Pages** (the committed set's and the state machine's) are objects beside the catalog object,
`<location>.committed/`, as `AtomicFileLog` keeps them.

## Positions

A position is a Kafka offset: the offset after the last record a read took, which is the
consumer's position, 8 bytes big-endian (K4). A checkpoint's `checkpoint_through` is the position
it covers; a view says the offset it fetched from (`LogView.start`). A log's stream starts at
offset 0 and holds no control batches (no transactions), so its offsets are contiguous, and a read
whose offsets skip one fails (`LogGapException`). The consumer is configured so that a fetch from
an offset Kafka no longer holds fails rather than skipping ahead (`auto.offset.reset` `none`).

A tail continues an earlier one if both are of the same topic id and its offset is at least the
earlier one's (exact, as a log that cannot replace itself must answer). A topic deleted and created
again restarts its offsets at 0, so the catalog object records the topic id, the log checks it
when it opens, and a read that finds the partition's end before a position it already reached
fails (K10).

## Writing

**An append** produces the record with the idempotent producer, `acks=all` (K3). The receipt is
the record's offset. Kafka has no conditional produce, so the log presents blind appends, and the
runtime's rules for unconditional appends apply (LOG.md "Unconditional appends"): a copy that lands
twice (a send that timed out and landed later, then a resend) applies once, by its id in the
committed set. The idempotent producer only saves copies from its own retries. Appends never race
for the end, so no writer waits after a lost race on this log: a rejection is replay's verdict on
the intention.

**A checkpoint** (`putCheckpoint`) reads the catalog object whole ("Reading": another writer's
checkpoint has likely replaced it since this client read it). If its `checkpoint_through` is past
the new checkpoint's position, it does nothing: a newer one covers more. At the same position, the
bytes must be the same (I11), else it fails. Before it, the checkpoint replaces the object
conditioned on the version read, and reads again after a lost race. The runtime then calls
`trim`.

**The trim** deletes nothing by default (K7). A checkpoint bounds how much a whole read replays,
not what the log stores, so the stream keeps every record, and Kafka's own retention is off (P5).
Given a lag T (`trim.lag.ms`), it deletes the records before the smaller of the new checkpoint's
offset and the offset at T ago, by the broker's append time (`deleteRecords` before the offset
`offsetsForTimes` finds). T keeps the records readers in flight need: a commit reads through its
write by position, from the replica it staged on, and a reader folds what follows its replica;
both read from an offset older than the newest checkpoint, and both fall back to a whole read if
the trim passed it. Kept, the stream grows by a record a commit, about half a kilobyte, or 1.8 GB
an hour at 1,000 commits a second.

## Reading

Every read is bounded by the high watermark: with `isolation.level` `read_uncommitted` and no
transactions, a consumer reads up to the offset that every in-sync replica holds (K5). The log
uses consumers it assigns to the partition itself, with no consumer group, so a read never
rebalances. Consumers are pooled, since one is not thread-safe.

| Read | Requests | What it returns |
|---|---|---|
| `read()` | the catalog object, read after the one held (one GET of its last 20 bytes if unchanged; two if replaced), then fetches from its `checkpoint_through` | the checkpoint and the records after it, to the high watermark |
| `readAfter(since)` | fetches from `since` | the records after it; `TrimmedException` if the trim passed it |
| `readAfter(since, catchUp)` | as `readAfter(since)`; where the first fetch finds more than `catchUp` records after `since` (and the log has not grown by `catchUp` records since a look found no checkpoint past its reader), the catalog object (one GET) unless the one held will do, then fetches from its `checkpoint_through` if that is past `since` | the checkpoint past `since` and the records after it; else the records after `since` ("Catching up") |
| `readThrough(receipt, since, wait)` | fetches from `since` until the receipt's offset is read | the records after `since`, through the receipt's at least; a whole read if the trim passed `since` |
| `readThrough(receipt, since, catchUp, wait)` | as `readThrough(receipt, since, wait)`, the receipt's offset saying, with no request, that `since` is at least that far behind; past `catchUp`, the catalog object as above, then fetches from its `checkpoint_through` if that is past `since` and not past the receipt's record | the checkpoint and the records after it through the receipt's; else as `readThrough(receipt, since, wait)` |
| `readThrough(receipt, wait)` | as `read()`, until the receipt's offset is read | `TrimmedException` if the object's checkpoint is past the receipt's record |
| `probe()` | a lookup of the catalog object, then as `read()` | the tail |

**The catalog object** is read whole by a read that looks for a checkpoint newer than the one the
client holds: a checkpoint's, a catch-up's ("Catching up"), a trim's that finds its checkpoint not
held. The log's whole reads (`read()`, `readThrough(receipt, wait)`, `probe()`) read after the one
held, `AtomicFileLog`'s tail read. The object is only ever replaced, so on S3 Standard and ADLS
(whose reads report their version; on GCS a lookup comes first) a read after the one held is one
GET of the object's last 20 bytes where it is unchanged, and two where a checkpoint replaced it:
those 20 bytes (another incarnation's, or none), then the object whole. A whole read is one GET
either way, of the whole checkpoint. Among N writers that compact in turn, a checkpoint follows
another writer's in all but one compaction in N, so a checkpoint reads whole, one GET where a read
after the object held took two; a writer whose own checkpoint the object holds GETs the checkpoint
where 20 bytes would do, as many requests and a checkpoint's bytes more, beside the checkpoint it
PUTs. A client that reads the log whole (tail reads off) reads it more often than the log
compacts, and finds the object unchanged mostly: 20 bytes. A writer's compaction after another
client's checkpoint reads the object once (`TestCompactionAfterACommit`), where reading through its
GC record from the checkpoint, and then the object after the one held for its own, would read it
three times.

**A fetch** (`KafkaRecordStreams.fetch`, under each read above) takes the records from an offset
to the partition's high watermark, and must know when it has reached it. A fetch response carries
the high watermark, but a consumer cannot be asked for it alone: its poll returns as soon as a
fetch brings records, and otherwise only when the poll's timeout passes, fetching again meanwhile
(the broker answers each fetch at once: `fetch.max.wait.ms` 0); and a consumer's fetch session
(KIP-227's incremental fetches) leaves a partition out of a response when its high watermark is
the one the session last reported, so a reader at the end does not learn from a fetch that it is
there. Waiting for a fetch's high watermark, a read at the end would wait out two polls. So a fetch
asks (K15):

- **from before the store's own append:** where an append this store sent (from any thread) was
  acknowledged past the offset, the fetch brings records, and the high watermark with them: it
  polls until it has read past that append and reached the high watermark a fetch reported, with
  no other request. A commit's read through its write is one, even where its record landed at
  the tail it read and the fetch brings only that record (errata D45 (stream log fetches own
  record): the segmented log sends no request there).
- **elsewhere:** it asks the partition's end offset first (`endOffsets`, a ListOffsets request to
  the leader, through the consumer that reads, which knows the leader), and returns at once if the
  offset is the end (or past it: a stream created again, K10); else it polls until its position
  reaches that end, taking the records before it.

A read never returns a record past the high watermark the store reported (the end it asked, or a
fetch's), never fewer than the store's own acknowledged appends past its offset (a response from
before one, or a new leader's lagging high watermark, is read past), and its records as served,
so a gap fails the log's read (K4). Consumers stay assigned to their partition between reads: a
consumer assigned again sends a Metadata request with its next read.

On one broker in Docker (Testcontainers, `KafkaReadProbe`, 300 of each, 512-byte records; fileio's
lab, run `kafka-tail-after`, 2026-12-07):

| Request or read | p50 / p99 (ms) | Requests it waits for | Sent on the wire |
|---|---|---|---|
| an append | 1.84 / 3.64 | 1 Produce | 1 |
| a read at the end (a reader up to date) | 0.95 / 3.39 | 1 ListOffsets | 1 |
| a read through the store's own append | 1.58 / 4.15 | 1 Fetch | 2 |
| a read of others' records | 2.36 / 5.61 | 1 ListOffsets, 1 Fetch | 3 |

As a poll returns records, the consumer sends the next fetch from where they end (Kafka's
pipelining), which the read does not wait for: the last column's extra fetch. A read larger than
one fetch returns (`max.partition.fetch.bytes`, at least `max.message.bytes`) fetches again.

A read of others' records waits for the end offset, then the fetch: one round trip more than a
fetch alone. The alternatives cost more:

- **The fetch's high watermark (`currentLag`)**, a poll of 100 ms at a time: a read at the end
  waits 199.80 / 200.75 ms (p50 / p99) and sends about 470 requests, a fetch every 0.4 ms, a read
  of others' records 1.56 / 3.82 ms (run `kafka-tail-before`, same broker, consumers assigned again
  for each read). Polls of about a round trip would fetch again within each, and a reader at the
  end still learns nothing from a fetch whose session reported its high watermark already
  (`currentLag` then asks a ListOffsets itself): two round trips or more at the end, and a number
  of fetches that depends on timing.
- **`fetch.max.wait.ms`**, already 0: the broker never holds a fetch; the wait is the client's.
  Raised, the broker would hold a fetch at the end, but the poll still waits for records or its
  timeout, and the held fetch delays the consumer's next fetch from that broker.
- **The admin client's ListOffsets** (the SPI's `endOffset`): it looks the leader up for each
  request, a Metadata request then the ListOffsets (2.34 / 5.42 ms, two sent).

A read fetches again from where it stopped when a fetch fails transiently: a leader change, a
broker restart, a dropped connection (K9). It fails only past the runtime's visibility wait. A
store may reset long reads under load, as Azure does the segmented log's, and a read that never
resumed would fail its load.

A whole read whose fetch from `checkpoint_through` finds it trimmed reads the catalog object again:
a compactor replaced it and trimmed in between. After 10 of those in a row (`StreamLog.ATTEMPTS`)
the read fails.

### Catching up

A reader folds only what follows its replica, so a reader that fell far behind would fold every
record since, however many checkpoints were written meanwhile; on a saturated client each read
then takes longer, and the next starts further behind (catalog-bench's w1 on Kafka, folding every
record, fell to 694 commits a second at 1,000 offered and to 204 at 3,000, its driver busy
folding). The runtime passes each read after a tail a hint, the records the compaction policy lets
the log grow past a checkpoint (LOG.md "Catching up": `fileio.catalog.max.append.count`, 1,000 by
default, or fewer where the records reach `max.append.size` first). A reader further behind than
that can expect a newer checkpoint, since writers compact at a point they draw past the limits
(K16):

- **When it looks.** The fetch a read sends anyway says how far behind it is, before it takes a
  record (`RecordStreams.fetch(name, from, patience, stopPast)`): the end offset a fetch asks first
  (K15), or the store's own acknowledged appends past the reader's offset, with no request; a read
  through a write knows it from its receipt's offset before it fetches. Within the hint the fetch
  goes on as any fetch, so a reader that keeps up sends no request more.
- **When it jumps.** Past the hint, the reader takes the catalog object it holds if that one's
  checkpoint is past its position and leaves no more than the hint to fold (a writer that
  compacted holds its own), else reads it, one GET, whole (it has likely been replaced, and a tail
  read would GET twice). If its `checkpoint_through` is past the reader's position, the read
  returns that checkpoint and the records after it, fetched from there, which the runtime replays
  afresh. A read through a write jumps only to a checkpoint not past its record (P3); one past it
  could not say whether the record applied, so the read takes the records after its position.
- **When there is none.** If the checkpoint is not past the reader's position (compactions lag,
  or fail), the read fetches the records as it would have, and no read of this log looks again
  until the stream holds the hint's records more than when it looked: a writer whose compactions
  are best effort costs a reader far behind one GET as the stream grows by that many, not one a
  read.

A reader that keeps up sends no request for catching up: at the end, one ListOffsets; for others'
records, a ListOffsets and a fetch; through its own record, one fetch. A reader far behind with a
newer checkpoint sends the ListOffsets its fetch asked (none through its own record), the catalog
object's GET, then the ListOffsets and fetches of a read from the checkpoint, and folds what
follows the checkpoint, where folding its backlog would cost the ListOffsets and the fetches of
the whole backlog (one per `max.partition.fetch.bytes` of records), and a fold of each record. A
look that finds no checkpoint costs the GET and a second ListOffsets, then the backlog's fetches.

## Request counts

`KafkaRecordStreams` counts its requests of Kafka on each calling thread, by kind: what a caller
that runs a writer a thread attributes to it (catalog-bench's u2). `requests()` returns the
calling thread's counts since its last `resetRequests()`, each kind a `Count`: requests, bytes of
records sent and received, wall time (the client's retries included), and how they ended other
than in success.

| Kind | One is | Ends other than in success |
|---|---|---|
| `produce` | an append | `errors`: refused or the topic missing, nothing landed; `timeouts`: of unknown outcome (a delivery timeout); acked = n - errors - timeouts |
| `fetch` | a consumer's poll, which returns every record of the fetch it waited for (`max.poll.records` unbounded): a read polls once, unless its records take more than one fetch. The fetch a poll pipelines as it returns records ("Reading") is not counted | `empty`: a poll that brought no record, waiting out its timeout (a stream created again); `errors`: a poll that failed |
| `list_offsets` | a lookup of the start, the end, or the offset at a time; and the end a read asks first, unless the store's own append lies past its offset ("Reading") | `errors` |
| `delete_records` | a trim's deletion | `errors` |
| `create_topic`, `delete_topic` | a topic's creation (an attempt) or deletion | `errors` |
| `describe` | a topic's id or configuration, or the cluster's brokers | `errors` |

## Creating the log

The runtime creates a log through `putCheckpoint` with a tail that says the log does not exist.
The creator:

1. names the topic `<topic prefix><log id>`, the log id taken from the checkpoint (K1), unless it
   was given a topic, which must never have been written to (its end offset 0);
2. creates the topic with the settings below, its preferred leader in the creator's zone (K12), or
   finds it created and empty;
3. creates the catalog object if absent: the checkpoint, `checkpoint_through` at the partition's
   end offset (0 for a new topic), and `stream`.

A creator that loses the object's creation to another log's checkpoint deletes the topic it
created, which no other log names, and the runtime reads the winner's log. One that loses to its
own checkpoint was this creation, retried.

## Failures

| What happened | The SPI's outcome |
|---|---|
| The producer refused the record before sending it (too large, unauthorized, unknown topic) | `LogRefusedException`: nothing landed |
| The delivery timed out (`delivery.timeout.ms`), or the connection dropped after the send | unknown: the record may land later, as a delayed append |
| The broker throttled the producer (quotas) | no exception: Kafka delays the reply; the throttle time is in the producer's metrics |
| A fetch from an offset the trim passed | `TrimmedException` (`readAfter`), a whole read (`readThrough` after a tail), the object read again (`read`) |
| A fetch failed transiently | fetched again, until the visibility wait passes |
| The catalog object's CAS lost | read again: a newer checkpoint covers more, or the same one landed |
| The partition's end is before a position the log reached | the read fails: the topic was recreated |

## Settings

**Topic:** 1 partition; `replication.factor` 3; `min.insync.replicas` 2;
`unclean.leader.election.enable` false; `cleanup.policy` `delete`; `retention.ms` -1 and
`retention.bytes` -1 (P5); `message.timestamp.type` `LogAppendTime` (the trim's clock);
`max.message.bytes` 4 MiB, the catalog's default inline update limit (set lower for a cluster
whose brokers take less). The runtime sends a larger record's inline updates to metadata files
instead, as on Azure's segments (K8). The creator takes the replication, `min.insync.replicas`
and `max.message.bytes` from its properties ("Configuration").

**Producer:** `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection` 5,
`linger.ms` 0, `retries` unbounded within `delivery.timeout.ms` (30 s, provisional),
`request.timeout.ms` 10 s, `max.block.ms` 10 s (how long a send waits for a topic's metadata),
`max.request.size` the `max.message.bytes` the client creates topics with and a batch's overhead.
One producer per log, shared by its commits.

**Consumer:** no `group.id`, `enable.auto.commit` false, `auto.offset.reset` `none`,
`isolation.level` `read_uncommitted`, `fetch.min.bytes` 1, `fetch.max.wait.ms` 0,
`max.partition.fetch.bytes` the topic's `max.message.bytes` and a batch's overhead,
`max.poll.records` unbounded, `client.rack` the creator's zone where it names one. Pooled by the
partition each is assigned to, and kept assigned between reads (K15).

**Admin client:** `request.timeout.ms` 10 s.

Every client setting but `group.id` and the serializers may be overridden by a property, so that
MSK's authentication (IAM, TLS) passes through.

**Brokers** must not create topics on their own (`auto.create.topics.enable` false, MSK's
default). The 3.9 producer cannot refuse it, so an append to a topic deleted under a log would
land at offset 0 of a new one; the log's next read refuses that, as a stream that went back (K10).
The consumers refuse auto-creation themselves (`allow.auto.create.topics` false).

**Placement (K14).** The paper's Kafka arms pair the log with S3 Standard, and Kafka runs on MSK,
provisioned, three brokers in three zones, run by catalog-bench's deployment (`deploy/aws`
`KAFKA=msk`), replication 3 and `min.insync.replicas` 2. S3 Standard spans a region's zones, so a
log in one zone beside it would be the pair's weak link; on three zones the log survives a zone's
loss, as the catalog object does, and two replicas stay in sync, so writes go on. S3 Express' arms
keep the one-object log, whose store is one zone's. MSK is managed (its KRaft controllers among
it), as the deployment's database is. The creator names its zone (K12), the driver's, and MSK sets
each broker's `broker.rack` to its zone's ID, so the topic's leader is in the driver's zone: a
commit's produce and its fetches stay in the zone, and the produce, `acks=all`, also waits for
each follower in sync, each in another zone, to fetch it, the slower of two zone crossings (about
a millisecond each, unmeasured), in parallel. A checkpoint's CAS goes to S3 Standard, which is
regional. No follower reads (`replica.selector.class` is unset): with the leader in the reader's
zone they would save nothing, and a follower's high watermark lags the leader's. catalog-bench also
keeps three EC2 brokers in the driver's zone (`KAFKA=ec2`), for debugging: one zone's durability,
no zone crossed.

**On MSK:** provisioned brokers, not MSK Serverless, which reportedly refuses `DeleteRecords` (the
trim) and allows two topic-admin requests a second. The brokers' `message.max.bytes`,
`replica.fetch.max.bytes` and `socket.request.max.bytes` must be at least the topic's
`max.message.bytes`, on any cluster. The client needs the rights to create topics, and to delete
records where it trims. MSK's default configuration turns unclean leader election on, which a
cluster's own must turn off (each topic the log creates does too). PLAINTEXT client connections
need MSK's unauthenticated access, which it allows beside or instead of IAM, SCRAM and TLS;
catalog-bench's deployment uses them, inside the VPC, and no TLS between brokers either, which MSK
says costs CPU and a few milliseconds on every replication an `acks=all` produce waits for.

## Configuration

A catalog keeps this log with `fileio.catalog.log` `kafka` (`KafkaLogs` opens it from the
catalog's properties); [CONFIGURATION.md](CONFIGURATION.md) lists each setting and its default.
The settings under `fileio.catalog.log.kafka.` are of two kinds. The log's own: the topic's
prefix (`topic.prefix`, `batavia-` by default) or a topic to create the log in instead (`topic`,
which must never have been written to), and the settings of the topic it creates
(`topic.replication.factor`, `topic.min.insync.replicas`, `topic.max.message.bytes`), all used
only to create a log; and T, the trim's lag (`trim.lag.ms`; unset, the trim deletes nothing: K7).
Every other setting under the prefix is a Kafka client's, passed to the producer, the consumers
and the admin client over the defaults above: the cluster (`bootstrap.servers`, which nothing
records), authentication, and the creator's zone (`client.rack`, K12).

The topic a log uses is the one its catalog object records, whatever a client is configured with,
as the segmented log's prefix is (LOG_SEGMENTS.md D13).

An engine that loads the catalog's runtime jar adds `kafka-clients` 3.9.2 to its class path for
this log, as it adds the Azure bundle for the log on Append Blobs: the jar holds intentlog-kafka
but not Kafka's clients, which a catalog on another log never loads
([ENGINE_INTEGRATION.md](ENGINE_INTEGRATION.md) "How an engine loads the catalog").

## Code

| Where | What |
|---|---|
| intentlog-core | `RecordStreams`: the SPI of a store of named, ordered streams of records with offsets. It creates, describes (id, record limit) and deletes a stream; appends and returns the offset; fetches from an offset to the high watermark, resuming after transient failures; reports the start and end offsets; finds the offset at a time; deletes before an offset. |
| intentlog-fileio | `StreamLog`: the `SharedLog` over a `RecordStreams` store and an `AtomicFileLog` in format 5 for the catalog object. |
| intentlog-kafka | `KafkaRecordStreams`: the SPI on kafka-clients 3.9.2 (the version the Kafka Connect IT uses), with a producer, a pool of consumers and an admin client. |
| intentlog-memory | `InMemoryRecordStreams`: the SPI in memory, with fault hooks. |
| iceberg-fileio-catalog | the opener: `fileio.catalog.log` `kafka` builds a `StreamLog` from the properties, as `azure-append` builds a `SegmentedLog`. |

kafka-clients stays out of every module but intentlog-kafka, on which the catalog depends
optionally. The runtime jar holds intentlog-kafka, not kafka-clients, which the engine adds
("Configuration"); its link check (`RuntimeJarIT`) resolves the jar's references to Kafka against
kafka-clients 3.9.2.

## Testing

1. **The stream contract** (`RecordStreamsContract`, intentlog-testkit): offsets, the high
   watermark, a fetch from a trimmed offset, the offset at a time, a topic recreated. It runs on
   `InMemoryRecordStreams` in `mvn test` and on a real broker in `mvn verify` (Testcontainers'
   Kafka module, KRaft, one broker), so the in-memory stream is held to Kafka's behavior. On the
   broker, `KafkaRecordStreamsIT` also holds each kind of read to its requests ("Reading") and a
   read at the end to well under a poll's timeout (K15); `KafkaReadProbe` (run by name,
   `-Dtest=KafkaReadProbe`) measures an append and each kind of read on that broker or another
   cluster (`-Dprobe.bootstrap`).
2. **The log contract** (`SharedLogContract`) on `StreamLog`, over the in-memory stream and over a
   real broker.
3. **The log's own rules** (`TestStreamLog`): the stream named after the log, a creator that
   loses deleting its stream, a log created only in a stream no one wrote to, a stream created
   again failing reads (K10), a fetch that skips an offset failing the read (K4), the trim's lag
   (K7) and a trim no checkpoint covers refused, a read through a write waiting for its record;
   and catching up (K16): a reader far behind with a newer checkpoint reads from it (one GET of the
   catalog object, two fetches), one within its hint sends no request more, one that finds no
   checkpoint looks again only after the stream grew by another hint, and a read through a write
   jumps only to a checkpoint before its record; and a checkpoint over another writer's reads
   the catalog object once, whole. Through the catalog, `TestKafkaLogCatchUp`: the
   hint follows `max.append.count`, set (20) or not (1,000). On a broker, `KafkaRecordStreamsIT`
   holds a fetch that may stop to its requests (the end offset alone; none from before the
   store's own appends).
4. **The commit-protocol fuzzer** on `StreamLog` (`TestStreamCommitProtocol`, through a
   `StreamLogHarness`). Writes may land and lose their reply, time out and land later, or fail
   before landing. Reads may fail part way, lag the high watermark, or meet a trim. Compactions
   race the readers. Its writers' policies compact every 0, 2 or 5 records, or never, so readers
   fall behind their hint with checkpoints between (statistic "catch-ups": in a fifth of tries a
   read replays a newer checkpoint, in one of twelve a look finds none). Its oracles are the
   testkit's. Calibration set `fuzz/mutants/stream.sh` breaks the log's own rules, each mutant
   caught by the fuzzer, `TestStreamLog` or `TestCompactionAfterACommit`: a trim past the newest
   checkpoint (P5), a fetch whose offsets skip (K4), a checkpoint over a newer one, a read through
   a write that stops before its offset, a positional read of a trimmed tail that reads on from
   the stream's start, a stream created again taken for the log's own (K10), a losing creator that
   keeps its stream, a log created in a stream someone wrote to; catching up's (K16): a reader
   that replays the newer checkpoint but skips the records between it and the high watermark it
   found (the fuzzer catches it as a replica that is not the log through its tail), a read
   through a write that jumps past its record, and a look that holds off no later look (both
   caught by `TestStreamLog` alone: the first leaves the outcome to the runtime's settling read,
   the second costs only requests); and the runtime's compaction after a commit on this log
   (LOG.md "Compaction"): one that checkpoints the replica the commit landed in rather than the
   one its GC record's read reached, one that reads the log whole, and a checkpoint that reads
   the catalog object after the one held rather than whole.
5. **The catalog suites** in `LocalCatalogMode`s on the in-memory stream (`KAFLOG*`; the whole log
   checked after each test, `CheckpointRoundTrip.assertEveryStreamCheckpoint`), and the fault and
   race fuzzers draw it a fifth of the time beside the one object, the shared log and Append
   Blobs: its requests meet their faults (Kafka throttles none: a throttle lands as a lost reply
   or fails before), and a writer whose knobs retire at once trims at once. A round's `stream`
   job runs the commit-protocol fuzzer (500,000 tries, 4 shards).

The shared-log TLA+ model (`SharedLogCommit.tla`) covers blind appends, separate checkpoints and
lagging reads. What it does not model is a log that keeps only its newest checkpoint, where a read
through a write may find that checkpoint past its record.

## Decisions

|     | Decision                                                                                                                                                   | Why                                                                                                                                                                                                                         |
| --- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| K1  | A log has a topic of its own, `<topic prefix><log id>`, partition 0. The log's creator creates it; a given topic must be empty.                            | No two logs can share a partition, so no record carries the log's id. The same reason as LOG_SEGMENTS.md D12.                                                                                                                      |
| K2  | The catalog object is `AtomicFileLog`'s, in format 5: the checkpoint, `checkpoint_through`, `stream`. It is replaced only by a checkpoint.                 | Reuses the object's code and frames, as the segmented log does (LOG_SEGMENTS.md D7). A distinct format keeps clients of one kind of log from reading another's.                                                                             |
| K3  | Appends are blind: the idempotent producer, `acks=all`; the receipt is the offset.                                                                         | Kafka has no conditional produce. The runtime commits blind appends. `acks=all` with `min.insync.replicas` 2 is P2.                                                                                                   |
| K4  | Positions are offsets after the last record taken, 8 bytes big-endian. A stream's offsets start at 0 and are contiguous; a read that skips one fails.      | The consumer's position is what a fetch resumes from. Contiguity holds for a topic without transactions or compaction, and checking it turns a store that lost records into a failed read, not a replica short of them.     |
| K5  | Reads end at the high watermark, with no transactions.                                                                                                     | Only records every in-sync replica holds can be read, and none is read before it is durable (P2).                                                                                                                           |
| K6  | `positionalReads`: a read after a tail and a read through a write from the tail's offset.                                                                  | A reader up to date pays one lookup of the end, and a commit one fetch through its record (K15).                                                                                                                            |
| K7  | The trim deletes nothing by default; given T, it deletes before the smaller of the newest checkpoint's offset and the offset at T ago. Kafka's retention is off. | A checkpoint bounds read time, not storage, and nothing in the evaluation depends on reclaiming the stream. Given T, it keeps what readers in flight read by position from offsets older than the newest checkpoint. |
| K8  | `maxRecordBytes` is the topic's limit; larger records go to metadata files as on Azure.                                                                    | Records are never fragmented (SPEC_TM.md "Size Budget").                                                                                                                                                                    |
| K9  | A read resumes after a transient fetch failure, within the visibility wait.                                                                                | A store may reset a long read under load (Azure does), and a read that never resumed would fail its load.                                                                                                                  |
| K10 | The catalog object records the topic id; the log checks it on opening, and a read that finds the end before a position it reached fails.                   | A recreated topic restarts its offsets, and equal offsets would join another log's records to a replica.                                                                                                                    |
| K11 | The code is `StreamLog` over a `RecordStreams` SPI, with Kafka in intentlog-kafka.                                                                         | As the segmented log over `SegmentStore`: the protocol is fuzzed on the in-memory stream, and the client library stays in one module.                                                                                       |
| K12 | A creator that names its zone (`client.rack`) assigns the partition's replicas itself, a broker of its zone first, so the preferred leader is in its zone. | Every produce and fetch goes to the leader. Left to Kafka, the leader's zone is chance, and a run's latency with it. Kafka moves leadership back to the preferred replica after a failure (`auto.leader.rebalance.enable`). |
| K13 | The catalog object holds only the newest checkpoint. A read through a write that finds it past its record (a compaction landed in between, and the read could not be by position) leaves the commit's outcome unknown. | Unlike one object or segments, a decoupled log needs a checkpoint only to bound how much a whole read replays. Positional reads make the unknown case rare; the fuzzer reaches it. |
| K14 | The paper's Kafka arms pair the log with S3 Standard, on MSK, provisioned: three brokers in three zones, the creator's among them, replication 3, `min.insync.replicas` 2. The topic's leader is in the creator's zone (K12); no follower reads. | S3 Standard spans zones, so the log does too, and survives a zone; managed, as the database is. A commit's produce and fetches stay in its zone; its replication crosses to the followers' zones, in parallel. Follower reads would save nothing with the leader in the reader's zone. |
| K15 | A fetch asks the partition's end offset first (ListOffsets, through the consumer that reads), returns at once at the end, and otherwise polls until it reaches that offset; from before the store's own acknowledged append, it fetches without asking, until it is past that append and at a fetch's high watermark. Consumers stay assigned to their partition between reads. | A poll waits out its timeout when its fetches bring no record, and a fetch session leaves out a partition whose high watermark it reported already, so a read at the end that waited for a fetch's high watermark would wait out two polls of 100 ms (`KafkaRecordStreamsIT#aReadAtTheEndAsksTheEndOffsetAloneAndReturnsAtOnce`). The end costs a reader up to date one round trip and a read of others' records one more; a commit's read through its write none. Assigning a consumer again asks for metadata. |
| K16 | A reader further behind the stream's end than the compaction policy's records per checkpoint (the runtime's hint) reads the catalog object and, if its checkpoint is past the reader's position (and, for a read through a write, not past its record), replays it and the records after it instead of folding the backlog. It learns the backlog from the fetch it sends anyway, and after a look that finds none looks again only once the stream has grown by another hint. | A client that falls behind would otherwise fold its whole backlog however many checkpoints were written, which on a saturated driver feeds on itself (w1 on Kafka, folding every record: 694 commits a second at 1,000 offered, 204 at 3,000). The threshold comes from the policy (`CompactionPolicy.recordsPerCheckpoint`), so a derived policy drives it unchanged. A reader that keeps up sends no request more, and best-effort compactions cost a reader far behind one GET per hint's growth of the stream. |

## Later

- **The contracts on the deployment's brokers.** `KafkaRecordStreamsIT` and `StreamLogOnKafkaIT`
  start a broker of their own in Docker; neither takes another cluster, so the stream and log
  contracts have not run on MSK's brokers (`KafkaReadProbe` measures any cluster,
  `-Dprobe.bootstrap`).
