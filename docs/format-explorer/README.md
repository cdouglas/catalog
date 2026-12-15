# Catalog File Explorer

A self-contained HTML page that shows catalog files (`AtomicFileLog`'s layout,
[ATOMIC_FILE_LOG.md](../ATOMIC_FILE_LOG.md)) byte by byte: the header, the checkpoint and each
record, in a Wireshark-style three-pane layout (hex, decoded tree, field detail). It decodes with
the format's schemas of record, intentlog-core's `log.proto` for the envelope of the checkpoint and
each record, and the catalog module's `catalog.proto` for the catalog's messages inside them, which
are embedded in the page as one schema with a set of scenarios. The scenarios are generated from the
codecs (`FormatExplorerFixtures`), and `TestFormatExplorer` fails the build when the embedded copy
is stale, so the page always shows what the implementation writes. Its build mode encodes one
message from a form generated from the same schema.

## Open the explorer

Open `index.html` in any modern browser via `file://`. No server is needed; the schema, the
scenarios, the decoder and the UI are all in the page.

Click any byte in the hex pane or any node in the tree to see the field's name, number, wire
type, declared type and `.proto` comment, and its decoded value. Enum values decode to their
names, and the 16-byte UUIDs and the compressed committed-transaction set to UUID strings.

## Load a catalog file

Click **"📂 Load catalog file…"** or drop a file anywhere on the page. The tree and hex panes
decode it as they do a scenario, which helps when triaging a corrupt or unfamiliar file. To get
the files a test suite writes, run it with `-Dexplorer.dump=<dir>` (see [Check the
decoder](#check-the-decoder)).

Inline table metadata (`InlineTable.metadata`, `CreateTableInline.metadata`,
`UpdateTableInline.full_metadata`) is decoded in the browser with `DecompressionStream('gzip')`
(and a view's inline metadata, `View`, `CreateView` and `UpdateView`'s `inline_metadata`, gzipped
view JSON, gets **Show recovered JSON**):

- **`CODEC_JSON_GZIP`**: gunzip, then the TableMetadata JSON, pretty-printed.
- **`CODEC_STRUCTURAL`**: gunzip, then the layout's top level: its version
  (`StructuralInlineMetadataCodec.FORMAT_VERSION`, which the page knows from its fixtures), the
  JSON without snapshots and metadata log, and the `snap_block` and `mdlog_block`, whose bytes the
  compact form lists. Snapshots are not rebuilt in the page; for that, use the Java codec
  (`StructuralInlineMetadataCodec.decodeFull`).

`AddSchema.schema_json` and `AddPartitionSpec.spec_json` are gzip-compressed JSON and get the
same two expanders: **Show recovered JSON** and **Show compact form**. The decode runs
asynchronously; a node clicked before it finishes shows a placeholder until the detail pane
re-renders.

## Build a message

**Build a message** opens build mode: pick a message type (any message in the embedded schema;
`Action` to start), fill in its fields in the form, and the hex, tree and detail panes show the
bytes, decoded from offset 0 as one message of that type. The form is generated from the schema:

- a scalar gets an input of its type: an integer in decimal (or hex after `0x`), `true` or
  `false`, a string's text (encoded as UTF-8), a bytes field's hex; an enum gets a dropdown of
  its declared values;
- each single scalar has a presence checkbox, and only a present field is written;
- a nested message has a checkbox that adds it, and a sub-form for its fields;
- a repeated field has **+ add**, and **remove** on each element; a map's entries are messages of
  `key` and `value`;
- a oneof is a dropdown of its members, or none.

A new form has every scalar outside a oneof present, each oneof's first member chosen, every
nested message absent and every repeated field empty.

**Random example** fills the form with a random message of the chosen type, a new one each
click: each scalar present nine times in ten, each oneof one of its members (so an `Action` is
any record's action), nested messages and lists less often the deeper they are, and values a
writer might write, by each field's name (names, paths, refs, times, snapshot ids, counts). Every
bytes field the page decodes is well formed: a `conflict_state` holds as many stamps as an
encoding's layout keeps, schema, spec, statistics, view and inline table metadata are gzipped
JSON (inline metadata with its codec `CODEC_JSON_GZIP`), a committed block's entries fall under
its node, and a record's id is a UUIDv7. Only `SnapshotPage.snapshots`, a structural snapshot
block, is left out. A random message is well formed bytes, not a record any writer would send:
its ids, versions and names need not agree with a catalog's. Its link holds its bytes, so it
opens again as drawn.

The form writes fields in the order the .proto declares them (a oneof's chosen member in its
slot), with the codecs' conventions
([SPEC.md, "Wire Format Details"](../SPEC.md#wire-format-details)):

- a present scalar is written, zero and the empty string included;
- a negative `int32` or enum is the 5-byte varint of its 32-bit two's complement, a negative
  `int64` the 10-byte varint of its 64-bit one; `sint32` and `sint64` are zigzag; `fixed64` and
  `fixed32` take a signed or an unsigned value, the bits of a Java `long` or `int`;
- a repeated number is packed, one length-delimited field and none when the list is empty,
  unless catalog.proto marks it `[packed = false]`; any other repeated field takes a tag an
  element;
- a map entry writes its key and its value.

A value that does not encode (not a number, outside its type's range, odd hex) is marked red,
and the panes keep the last bytes that did. **Reset** goes back to the bytes build mode opened
with, and **Back to scenarios** leaves it.

### Links to a message

`index.html#build=<MessageName>:<lowercase hex>` opens build mode with those bytes in the panes
and the form read from them, and each edit of the form rewrites the hash, so the address always
links to what the panes show. For example, `#build=Action:420a080310071a046d61696e` is an
`Action` whose `read_table` (field 8) is a `ReadTable` with `id` 3, `version` 7 and `refs`
`["main"]`. `#build=<MessageName>` with no colon opens the message's new form. A link whose
message the schema lacks, or whose bytes are not hex, opens a new form with a note saying so.

The form holds what it can read of a link's bytes. Bytes it cannot hold as they are still decode
in the panes as they are, and the bar above the panes lists each thing the form leaves out or
would write otherwise: a field the schema lacks, a wire type the declaration does not allow, a
single field written twice, two members of a oneof, fields out of declaration order, packing
other than the codecs', a varint longer than the one the form writes, invalid UTF-8, or bytes
that end inside a field (the form holds what came before them). The first edit rewrites the
bytes as the form encodes them.

## Conflict stamps

`Table.conflict_state` and `InlineTable.conflict_state` hold the catalog's conflict encoding's
state of the table. Under the concern encodings it is `ConcernStamps`: stamps, each the table
version at which something last changed (0: never since the table was created), as the varints
of one packed field 1, in this order: the concerns the encoding keeps; then each ref kind's
buckets (`ADVANCE`, `RESET`, `DROP`); then the buckets of each partition kind it keeps
(`DELETES_ADDED`, `DATA_ADDED`, `DATA_REMOVED`). The tree shows the field's stamp count, and
selecting it shows its non-zero stamps by name (`schema`, `ref ADVANCE, bucket 0`,
`partition DATA_ADDED, bucket 12`) with their versions and bytes, and how many are 0.

The layout is the encoding's (`ConcernStamps.Layout`: only the stamps its witnesses read), at
the bucket counts the file's `Checkpoint.conflict_encoding` names with it (absent: `lamport`).
At the default 16 ref and 64 partition buckets:

| Encoding | Concerns | Ref stamps | Partition stamps | Stamps |
|---|---|---|---|---|
| `lamport` | none: it keeps no `conflict_state` | | | 0 |
| `lamport-minus-properties` | 1: other than properties | none | none | 1 |
| `concern-vector`, `manifest-window` | 6: `TableChange.Concern`'s properties, schema, partition specs, sort orders, the table, snapshot removal | 3 kinds × 16 | none | 54 |
| `blind-append` | the same 6 | 3 kinds × 16 | `DELETES_ADDED` × 64 | 118 |
| `partition-vector` | the same 6 | 3 kinds × 16 | 3 kinds × 64 | 246 |

Without a checkpoint (in build mode), the page takes the encoding whose layout at the default
counts has as many stamps as the field holds; a dropdown picks another. It flags a stamp count
other than the layout's (the decoder refuses the state), stamps not in one packed field (the
decoder reads them, but `ProtoCodec` writes one), a field other than stamps, and a
`conflict_state` that is empty or all zeros, which `ProtoCodec` leaves out.

The ref calculator under the stamps takes a ref's name and gives its bucket by the catalog's
hash, `MURMUR3_X86_32`: `(murmur3(utf8(name)) & 0x7fffffff) % buckets`, Iceberg's bucket hash
(Murmur3 x86 32-bit, seed 0) and exactly Iceberg's `bucket[n]` of the name as a string. Of 16
buckets, `main` is in bucket 0, `b` and `wap` in 3, `audit` in 13; the spec's example,
`iceberg`, hashes to 1210000089, bucket 9. It shows the three stamps of that bucket, which every
ref in it shares.

The `serializable-read-witness` scenario's checkpoint holds two tables' `partition-vector`
stamps (and `snapshot-paging-bring-back`'s one table's). This link builds a `Table` at version 5
whose `concern-vector` stamps say its schema changed at version 3 and the table itself at 2, and
that a branch of bucket 0 (`main`'s) advanced at 5 and was reset at 4:

```
index.html#build=Table:0801100518012201742a016d32380a36000300000200050000000000000000000000000000000400000000000000000000000000000000000000000000000000000000000000
```

## What it flags

Nodes marked ⚠ (red) are explained in the detail pane:

- **QUIRK**: a negative int32 (a late-bound id, a `-1` version) is a 5-byte varint, not
  proto3's 10-byte sign extension. `ProtoCodec.writeRawVarint(int)` shifts a 32-bit int right
  unsigned; readers generated by `protoc` accept the short form.
- **SCHEMA DRIFT**: bytes that depart from catalog.proto. These are a field the schema lacks, a
  wire type its declared type does not allow, an enum value it does not declare, or a repeated
  number written packed where the schema says `[packed = false]`. In a file the current code
  wrote, drift means catalog.proto or the codec is wrong. In an older file it means the format
  changed since.

## Bundled scenarios

| # | Name | Teaches |
|---|------|---------|
| 1 | `empty-bootstrap` | header, framing, the root namespace row, the Action oneof; the catalog's first record (`SetConflictEncoding`, `SetSnapshotPaging` at the defaults), as `FileIOCatalog.initialize` writes it; a late-bound create |
| 2 | `txn-multi-action-with-late-bind` | a create naming a namespace created in the same transaction; 5-byte negative varints |
| 3 | `create-table-inline-gzip` | inline metadata in `CODEC_JSON_GZIP`; a CAS write (checkpoint + the commit's record) |
| 4 | `create-table-inline-structural` | inline metadata in `CODEC_STRUCTURAL`, segment by segment |
| 5 | `update-table-inline-delta` | an append as a `TableMetadataDelta`: fixed64, zigzag sint64, the deepest nesting |
| 6 | `evolve-table-inline-delta` | schema, partition spec, sort order and property updates in one delta |
| 7 | `statistics-expiry-and-location` | `SetStatistics` and `RemoveStatistics`, `SetPartitionStatistics` and `RemovePartitionStatistics` (statistics files as gzipped JSON); an expiry that removes a schema and a spec with its snapshot (`RemoveSchemas`, `RemovePartitionSpecs`); `SetTableLocation` |
| 8 | `pointer-multi-table-conflict-retry` | atomic multi-table commits, version-based conflicts, a rejected record left in the log |
| 9 | `inline-multi-table-conflict-retry` | the same with inline tables and deltas |
| 10 | `concurrent-creates-bound-at-replay` | four writers of one snapshot: replay binds their ids in log order; creates by name (`namespace_removals`, the default) of different names commit together, one by namespace (`namespace_version`) serializes on the parent's version |
| 11 | `create-by-name-aba` | a namespace's `removals` in the checkpoint; a create by name whose name was taken and freed again before its record landed, rejected (S2) |
| 12 | `rename-table-across-namespaces` | `RenameTable` (Action 11), and a stale update it rejects |
| 13 | `views-inline-and-pointer` | views (docs/VIEWS.md): a `View` row in the checkpoint (`min_reader_version` 2), `CreateView` inline, a table create rejected on the view's name, an `UpdateView` that moves the view to a metadata file, `RenameView` |
| 14 | `property-changes-versioned-and-by-key` | `fileio.catalog.property.merge`: a namespace's properties set and removed versioned (`properties_version`) and by key (`MergeByKey`), the versioned change rejected where the same change by key lands; a view's properties changed versioned and by key (`UpdateView`'s `versioned_properties` and `merged_properties`, each a `SetViewProperties`); `DropView` and `DropNamespace` in one transaction |
| 15 | `inline-manifest-list` | an inline-ML table: the manifest pool, per-snapshot indices, `AddManifestDelta.position`; what a delta names by reference: manifests by UUID and number under the table's prefix, removals by index in the parent's list, the parent's summary entries, the delta's one new snapshot's id |
| 16 | `compaction-with-committed-set-gc` | the committed-transaction set, its GC horizon and the unknown answer below it |
| 17 | `compaction-pages-committed-set` | a CAS write that pages the committed set: the floor, a page reference (`CommittedPageRef`), the inline blocks above the floor, and a `PageOut` record that seals the next block |
| 18 | `concurrent-appends-merged` | `SetConflictEncoding` (manifest-window); two appends to one version, both committed: replay merges the second where it lands (re-parented, renumbered, its list on the first's) |
| 19 | `concurrent-append-refused` | the same race with an expiry between: the second record names its expired parent by reference and is refused; its writer's retry commits |
| 20 | `serializable-read-witness` | partition-vector's `conflict_state` in the checkpoint (`ConflictEncoding`, each `InlineTable`'s stamps); a serializable catalog transaction's `ReadTable` naming the refs it read (a read witness), admitted where only a property of the table it read changed since, and rejected (`ref: advanced`) where that table's main moved |
| 21 | `snapshot-paging-bring-back` | snapshot paging at blocks of 2 and a window of 1 (`SnapshotPaging` in the checkpoint): an inline-ML table's `SealedBlock`s, a rollback onto a sealed snapshot that brings it back with a Merkle proof (`BroughtBack`), and an append on it |
| 22 | `a-day-of-commits` | a structural-codec inline-ML table after 100 appends (merges every few), an expiry and a CAS write, measured against the metadata.json files and manifest lists Iceberg writes for the same history |

Each record's note says what it does and how replay treats it. Notes on the whole file appear
under the scenario's description.

## Regenerate the fixtures

`FormatExplorerFixtures` builds each scenario the way a writer builds a catalog file. Each record
holds the intention `CatalogMutation.intention` makes for a change to the snapshot its
writer read (a catalog's first record, the actions `CatalogLog.bootstrap` sends), a CAS write is
a checkpoint of the base followed by the commit's record, and an inline delta is the one
`InlineDeltaCodec.computeDelta` sends (inline-ML manifest updates, and a rollback onto a sealed
snapshot with its proof from `SnapshotPages.bringBack`, are written by hand). Transaction ids,
table UUIDs and times are pinned, so the bytes are stable. Generation fails unless each file
conforms to catalog.proto and replays to the outcome its notes describe.

```bash
# From fileio-catalog/: regenerate, writing index.html in place
mvn test -Dtest=FormatExplorerFixtures -Dexplorer.regenerate=true
```

The generator also writes `target/format-explorer/fixtures.json`. Regenerate after any change to
catalog.proto, `ProtoCodec`, `InlineDeltaCodec`, the inline metadata codecs or the writer's
action building; `TestFormatExplorer.fixturesAreCurrent` fails until you do.

`TestFormatExplorer` runs with every `mvn test`. It checks that:

- each codec field-number constant numbers a field catalog.proto declares, under a name that says
  the same, and each declared field has a constant;
- the embedded fixtures equal the generated ones. Gzip output depends on the JDK's zlib build, so
  this check runs only where the fixtures' `deflateProbe` matches, and is skipped elsewhere;
- each embedded scenario conforms to catalog.proto.

Every catalog file the test suites and fuzzers write is checked against catalog.proto too
(`CatalogProto`, called from `CheckpointRoundTrip`).

## Check the decoder

`check.mjs` runs the page's own decoder in Node (18 or later), with no browser. It reports any
file that fails to decode, has schema drift, holds a structural payload of a layout version the
page does not know, or has bytes outside every leaf node. It also prints how many of
catalog.proto's messages the files used.

```bash
node docs/format-explorer/check.mjs                      # the embedded scenarios
mvn test -Dtest=TestLocalCatalog -Dexplorer.dump=target/explorer-dump
node docs/format-explorer/check.mjs target/explorer-dump # every file the suite wrote
```

## Check the builder

`build-check.mjs` checks build mode's encoder against the codecs, in Node with the page's own
code. It reads every message in the embedded scenarios (and in the catalog files given) into the
form's model, encodes the model as the form does, and compares the bytes with the codec's. It
lists each difference by message and field, with an example and the form's note on it:

- **order**: the codec writes the fields in another order than the form, which writes them in
  declaration order;
- **framing**: a field written packed where the form writes a tag a value, or the other way;
- **left out**: a field the form cannot hold (one the schema lacks, a wire type its declaration
  does not allow);
- **value**: a field whose bytes differ, such as a varint longer than the form writes.

A difference inside a nested message is listed at that message, not again at the messages that
hold it. It also checks that every message's new form encodes, reads back to the same bytes and
decodes without drift; that forty random examples of every message (seeds 1 to 40) do too, decode
in the panes with no quirk and nothing malformed, hold gzip that unzips to JSON and stamps as
many as an encoding's layout keeps, and encode the same when drawn again from their seed; and
that the link in [Links to a message](#links-to-a-message) reads as it says. It exits 1 on any
difference.

```bash
node docs/format-explorer/build-check.mjs                      # the embedded scenarios
node docs/format-explorer/build-check.mjs target/explorer-dump # and every file a suite wrote
```

It finds none: the codecs write each message's fields in the order catalog.proto and log.proto
declare them (`CatalogProto`, which walks every catalog file the suites write, rejects one that
does not), with the conventions above, so the form writes every message of the scenarios byte for
byte as the codec did.

## Where record bytes go

`anatomy.mjs` decodes every Nth record of a log the contention driver captured
(`bench/results/captures/<label>-<hash>/log.bin`, `capture_log`) with the page's decoder and sums
the bytes of each leaf field by its schema path, its tag and length included; a map's entries are
split by key (`CompactSummary.extra{iceberg-version}`). It writes
`bench/results/anatomy/<capture>/`, which the lab reads as the source `anatomy`.

```bash
node docs/format-explorer/anatomy.mjs --every 50 bench/results/captures/cap-i1-*
```

## Files

- `index.html`: the explorer (HTML, CSS, JS and the embedded fixtures)
- `check.mjs`: the headless decoder check
- `build-check.mjs`: the headless check of build mode's encoder against the codecs
- `anatomy.mjs`: record bytes by field, over a captured log
- `../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/FormatExplorerFixtures.java`:
  the fixture generator
- `../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestFormatExplorer.java`: the
  drift and freshness checks
- `../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CatalogProto.java`: the
  catalog.proto parser and conformance check
