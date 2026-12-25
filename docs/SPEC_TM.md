# Inline Table Metadata (TM)

This document specifies the inline-table-metadata extension to the catalog
format: how tables can store their `TableMetadata` directly in
the catalog instead of in external `metadata.json` files. See
[SPEC.md](SPEC.md) for the base catalog format and [SPEC_ML.md](SPEC_ML.md) for the
manifest-list extension that builds on this one.

## Why

In pointer storage, every table update is a two-write operation: write a
full `v<N>.metadata.json` to storage, then atomically commit an
`UpdateTableLocation` action pointing to that file. A typical data commit
adds ~700 bytes of new information but rewrites the full metadata file
every time. After 10 commits, ~92% of every write is redundant.

Inlining table metadata changes into the catalog intention record:

- reduces a commit to a single atomic write;
- eliminates orphaned metadata files on commit failure;
- shrinks per-commit payload from 2–700 KB (full metadata rewrite) to a
  few hundred bytes (delta mode: a data commit's log record measures
  ~0.35–0.39 KB in [sample/](sample/README.md));
- lets the catalog serve table metadata directly (no external read).

## Storage Model

A table is either **pointer** (external metadata file) or **inline**
(metadata in catalog). The `Checkpoint` message stores pointer tables in
`tables` (field 11) and inline tables in `inline_tables` (field 13). A
table ID appears in exactly one. Pointer and inline tables can coexist in
the same catalog; individual tables can transition between modes.

### `InlineTable` Message

```protobuf
message InlineTable {
  int32  id                   = 1;
  int32  version              = 2;
  int32  namespace_id         = 3;
  string name                 = 4;
  bytes  metadata             = 5;  // codec-encoded TableMetadata; codec
                                    //   identified by `metadata_codec`
  string manifest_prefix      = 6;  // per-table path dictionary: the
                                    //   metadata directory (see below)
  InlineMetadataCodec metadata_codec = 9;  // required, 0 included (see
                                           //   "Inline-TM codecs")
  bytes  conflict_state       = 10; // the conflict encoding's state of the
                                    //   table (SPEC.md "Conflict Encodings")
  repeated ManifestFileEntry     manifest_pool  = 7;  // see SPEC_ML.md
  repeated uint32 pool_ordinals = 12;  // see SPEC_ML.md
  uint32 next_ordinal         = 11; // see SPEC_ML.md
  repeated SnapshotManifestRefs  snapshot_refs  = 8;  // see SPEC_ML.md
  repeated SealedBlock sealed_blocks = 13;  // "Sealed snapshot blocks"
}
```

`metadata` is opaque bytes produced by an `InlineMetadataCodec`
(`structural` by default, `gzip` for diagnostic / portable use; see
"Inline-TM codecs" below). The codec is identified on the wire by
`metadata_codec`, so different `InlineTable` records and different
`UpdateTableInline` actions can carry different codecs within the same
catalog file. Storing the bytes opaque keeps the catalog codec decoupled
from `TableMetadataParser`.

Fields 7, 8, 11 and 12 belong to the manifest-list extension (see
SPEC_ML.md), field 13 to snapshot paging ("Sealed snapshot blocks"). Field 6,
`manifest_prefix`, is a per-table dictionary entry: the table's metadata
directory (its `write.metadata.path`, or its location's `metadata/` folder)
when it went inline, a create or a return from pointer storage, which replay
derives from the metadata (empty if it does not decode) and a checkpoint
copies. A manifest `SnapshotProducer` named under it (`<commit
UUID>-m<N>.avro`) is written as the UUID's 16 bytes and N
(`ManifestFileEntry.manifest_uuid`, `manifest_number`), in the table's pool
and in its deltas; any other path is written whole (`manifest_path`). A
delta that names a manifest so states the digest of the prefix it is under
(`TableMetadataDelta.manifest_prefix_digest`), and does not merge where the
table's prefix differs: a table that left inline storage and returned under
another location. On the version its writer read the prefix is the writer's,
and a delta whose digest is another fails the read. A manifest list's path
(`AddSnapshot.manifest_list`) is written whole.

### Inline-TM codecs

Inline `TableMetadata` bytes pass through one of two codecs. Decode is
always driven by the per-record codec tag on the wire — the writer's
configured codec only affects newly-written records. A tag the reader does
not know, in a record or a checkpoint, fails the read: replay keeps the
metadata as bytes until a load, so it would otherwise land a table no load
could read.

| Codec | Tag | When used |
|-------|-----|-----------|
| `structural` | `1` (`CODEC_STRUCTURAL`) | Default. Strips the snapshots and metadata-log arrays out of the canonical JSON envelope and re-encodes them as a binary-structural columnar block (RLE schema ids, templated manifest-list paths, per-snapshot dictionary summaries). 40% smaller than gzip-JSON at the corpus median; 4–7× faster on lazy-decode workloads. |
| `gzip`       | `0` (`CODEC_JSON_GZIP`) | Iceberg-style `Codec.GZIP` JSON. Diagnostic / portable fallback. Compatible with any tool that knows how to read `metadata.json.gz`. |

Every gzip stream the inline codecs write (both codecs' metadata, and the
schemas and specs of deltas, below) is compressed at the fastest level
(`Deflater.BEST_SPEED`): a checkpoint encodes every inline table changed
since the last one, and in the ingest benchmark the fastest level made a
compaction a fifth faster for 14% more inline metadata bytes, 1% of the
checkpoint. A reader decodes any level alike.

The codec selection is recorded in `InlineTable.metadata_codec` and in
the codec field of each `CreateTableInline` / full-mode
`UpdateTableInline` action. The tag is written on every such record,
gzip's 0 included, and the decoder rejects a record without it.
Both codecs preserve the same `TableMetadata` semantics; the on-disk
shape differs only in how the snapshots and metadata-log are serialized.

**Sentinel handling for inline manifest lists.** Both codecs serialize a
snapshot's `manifest_list` path as written — if the snapshot's
`manifestListLocation()` is the catalog sentinel
`inline://<snapshotId>`, that string is what lands on the wire.
`InlineSnapshot` (whose `manifestListLocation()` returns `null`) must be
rewritten to a `BaseSnapshot` carrying the sentinel before encode —
see "Commit Protocol" below. This keeps both codecs codec-uniform on
the wire and matches what `wrapInlineManifests` expects on read.

## Delivery Modes

When an inline catalog commits a table update,
`FileIOTableOperations.stageUpdate()` takes the first of three modes
whose payload fits in `fileio.catalog.inline.max.update.size` (default
`InlineDeltaCodec.APPEND_LIMIT` = 4 MiB - 4096, leaving a safety margin
for framing), and whose record fits in what the catalog's log stores
(see "Size Budget"):

| Mode        | Payload                            | When used                                   |
|-------------|------------------------------------|---------------------------------------------|
| **Delta**   | Structured `TableMetadataDelta`    | The table is inline (common path for data commits and DDL) |
| **Full**    | Encoded `TableMetadata`: on an inline table, head only (`head_only`): its head with only the snapshots the version it read lacks and its refs' targets, with the ids of that version's snapshots it drops (replay keeps the others, in their order, then appends the new ones); on a pointer table, the whole table, which replaces it | No delta: the table is a pointer table (re-inlining), the delta does not fit, or `computeDelta` returns none: it finds no update, or cannot express the change (a format-version upgrade, a removed ref, a change to the encryption keys, an id collision, a new schema or spec that replay would number otherwise, a new sort order or spec that does not bind to the commit's schema, a last column or partition id other than the larger of the base's and the highest field id in the commit's new schemas or specs, new snapshot-log entries other than replay's: none if main did not move, else one, last, for main's new snapshot at the snapshot's own timestamp if the commit added it and at last-updated-ms otherwise (a rollback), new snapshots whose sequence numbers or row ids do not follow the base's) |
| **Pointer** | Metadata file location (`UpdateTableLocation`) | Neither fits, or a new inline-ML snapshot restates a pooled manifest (see [SPEC_ML.md](SPEC_ML.md)): the table leaves inline storage (eviction) |

Manifest updates of new inline-ML snapshots count toward the payload
(see [SPEC_ML.md](SPEC_ML.md)). A create is full mode or pointer mode by
the same rules. A single transaction may contain actions in different
modes for different tables. A delta that fits keeps a table inline
however large its full metadata grows; only the update's size is
bounded. A delta keeps the table's codec: replay re-encodes with the
base record's, so a table changes codec only with a full-mode update.

A replace transaction's delta restates its replacement's current schema,
default partition spec and default sort order (`LogCatalog`'s table
builder marks its operations, and `restateReplacement` adds a
`SetCurrentSchema`, `SetDefaultSpec` or `SetDefaultSortOrder` the diff
left out). A replace restates them, but a diff from the version it read
carries them only where they differ there: replacing a table that has no
snapshot with its own schema gives the delta of a first append to an empty
table, which a merging encoding may land on a version where another writer
changed the schema, and the change would stay, where Iceberg's retry of
the replace rebuilds the replacement on that version
(`TestCatalogRegressions$ReplaceRestatesTheSchema`; on a version with
snapshots, `$ReplaceIsNotAnAppend`). Replay applies a delta
that sets any of the three only on its version, under every encoding
(`TableChange`), and on that version they change nothing. Iceberg's REST
client restates them for the same reason: a REST server applies a
replace's updates to the table it holds.

A delta also carries the default sort order and the location the commit's
own changes set (`TableMetadata.changes()` after its base's, as a REST
client sends a transaction's) where they end as the base has them: a table
transaction that set another sort order and set it back sends
`SetDefaultSortOrder` to the order it kept, and one that moved the location
and back, `SetTableLocation`. Iceberg's retry and a REST server set them
again, so a record that carried neither would merge over another writer's
change of either since, which would stay. As with statistics (below), they
ride only on a delta that changes the table otherwise.

### Action Messages

```protobuf
message CreateTableInline {
  int32  id                = 1;   // late-bound (negative)
  int32  namespace_id      = 3;   // negative if created in this transaction
  oneof namespace_condition {     // as CreateTable's (SPEC.md)
    int32 namespace_version  = 4; // must match; -1 if late-bound
    int32 namespace_removals = 9; // must match, and the name free; -1 if late-bound
  }
  string name              = 5;
  bytes  metadata          = 6;   // codec-encoded full TableMetadata
  InlineMetadataCodec metadata_codec = 7;  // required, 0 (gzip) included
  TableMetadataDelta  delta          = 8;  // optional: manifest updates of
                                           //   the create's inline-ML
                                           //   snapshots (see below)
}

message UpdateTableInline {
  int32 id                  = 1;
  int32 version             = 2;  // must match current

  oneof payload {                              // exactly one; an eviction is an
    TableMetadataDelta delta             = 3;  //   UpdateTableLocation
    bytes              full_metadata     = 4;  // codec-encoded TableMetadata
  }
  InlineMetadataCodec full_metadata_codec = 6;  // required with full_metadata,
                                                //   0 (gzip) included; absent otherwise
  TableMetadataDelta  ml_delta            = 7;  // optional, with full_metadata
                                                //   only: manifest updates
                                                //   (see SPEC_ML.md)
  bool                head_only           = 10; // full_metadata holds the head
                                                //   and only the snapshots
                                                //   `version` lacks (and its
                                                //   refs' targets); only on an
                                                //   inline table
  repeated int64      removed_snapshot_ids = 9; // with head_only: the snapshots
                                                //   of `version` it drops
  bool                pinned              = 8;  // applies only on `version`,
                                                //   whatever the encoding
  repeated BroughtBack brought_back       = 11; // sealed snapshots it brings
                                                //   back inline first ("Sealed
                                                //   snapshot blocks")
  repeated SealedBlock imported_blocks    = 12; // with a full update of a
                                                //   pointer table in a catalog
                                                //   that pages: its history in
                                                //   import pages ("Pointer →
                                                //   Inline")
}
```

`CreateTableInline` verifies the same way as `CreateTable`: its name binds
in its namespace by the condition it names, and its namespace may be
late-bound (SPEC.md §"Action Verification Rules"); and its `delta`'s lists
must give each manifest one entry (`pool: restates a pooled manifest`,
SPEC_ML.md). `UpdateTableInline`
verifies through
the catalog's conflict encoding, like `UpdateTableLocation` (SPEC.md
§"Conflict Encodings"): under `lamport`, on the table version. A delta the
encoding admits on a later version is finalized there ("Late-bound
fields" below). `pinned` holds an update to its version under every
encoding: `LogCatalog.commitTransaction` sends a transaction's delta of
snapshots and their branches' moves unpinned, from the version it first read,
and pins any other update of a table it writes, which must be at that version
(errata D12 (other txn updates pin version)), and a table commit pins an
update Iceberg commits once (a schema or spec update,
a ref change through `manageSnapshots`: `LogCatalog.commitsOnce`; a
replace).

`CreateTableInline.delta` carries the manifest updates of the inline-ML
snapshots a create transaction commits with the table (e.g.
`createTransaction().newFastAppend()`), built as a full-mode update's
are (`manifestUpdates(..., full=true)` in `FileIOTableOperations.stageCreate`):
the table's first snapshot sends its whole list, and a later snapshot a
delta against its parent's, so the payload may hold `RemoveManifestDelta`
updates too, or none (snapshots that add no manifests). The action's
`apply` lands it with `addInlineTable` through
`InlineDeltaCodec.applyManifestsOnly`, the hook a full-mode update uses,
which also registers each inline snapshot of the new metadata that has
no list yet. Absent for a create without inline-ML snapshots.

## Delta Structure

A delta is an ordered sequence of metadata updates, each describing one
logical change to `TableMetadata`. These correspond to Iceberg's
`MetadataUpdate` types.

```protobuf
message TableMetadataDelta {
  int64 last_updated_ms = 2;   // required: the committed last-updated-ms,
                               //   which replay sets
  int64 base_last_sequence_number = 3;  // the writer's base's; absent in a
  int64 base_next_row_id          = 4;  //   delta of manifest updates only;
                                        //   base_next_row_id for v3 only
  repeated TableMetadataUpdate updates = 1;
  fixed32 manifest_prefix_digest  = 5;  // CRC32 of the manifest prefix it
                                        //   names added manifests under
}

message TableMetadataUpdate {
  oneof update {
    AddSnapshot             add_snapshot               = 1;
    SetSnapshotRef          set_snapshot_ref           = 2;
    RemoveSnapshots         remove_snapshots           = 3;
    AddSchema               add_schema                 = 4;
    SetCurrentSchema        set_current_schema         = 5;
    AddPartitionSpec        add_partition_spec         = 6;
    SetDefaultPartitionSpec set_default_partition_spec = 7;
    AddSortOrder            add_sort_order             = 8;
    SetDefaultSortOrder     set_default_sort_order     = 9;
    SetTableProperties      set_properties             = 10;
    SetTableLocation        set_table_location         = 11;
    AddManifestDelta        add_manifest               = 12;  // SPEC_ML
    RemoveManifestDelta     remove_manifest            = 13;  // SPEC_ML
    RemoveSchemas           remove_schemas             = 14;
    RemovePartitionSpecs    remove_partition_specs     = 15;
    SetStatistics           set_statistics             = 16;
    RemoveStatistics        remove_statistics          = 17;
    SetPartitionStatistics  set_partition_statistics   = 18;
    RemovePartitionStatistics remove_partition_statistics = 19;
    ExportManifests         export_manifests           = 20;  // INLINE_MANIFESTS
    SetTableProperties      merged_properties          = 21;  // by key
  }
}
```

A change of properties alone goes in its writer's form
(`fileio.catalog.property.merge`): `set_properties`, versioned, as in every
delta that changes more than properties, or `merged_properties`, by key,
only in a delta of properties alone and none beside it `set_properties`; in
any other delta it fails the read. What each reads where it lands is in
[SPEC.md](SPEC.md#property-changes) "Property Changes".

### AddSnapshot

The dominant case (~99% of table updates). Fields whose value replay
derives from the base metadata are not transmitted.

```protobuf
message AddSnapshot {
  fixed64        snapshot_id          = 1;
  string         manifest_list        = 2;   // the path, whole; empty for
                                             // inline-ML snapshots
  CompactSummary summary              = 3;   // typed summary, not a map
  sint64         timestamp_delta_ms   = 4;   // signed delta from the delta's
                                             // last_updated_ms
  int32          schema_id            = 5;   // present (0 included) unless it is
                                             // the base's current schema
  int64          added_rows           = 6;   // v3+: present, 0 included
  fixed64        parent_snapshot_id   = 7;   // the parent; absent: no parent
  int64          first_row_id         = 8;   // present whenever the snapshot
                                             // has one, 0 included
  string         key_id               = 9;   // optional: encrypted tables
  CommitFootprint footprint           = 10;  // optional: what the producer's
                                             // commit depends on (below)
}

message CommitFootprint {
  FootprintKind kind = 1;
  repeated FootprintCheck checks = 2;        // VALIDATED: what its retry checks
}
enum FootprintKind {
  FOOTPRINT_KIND_UNSPECIFIED = 0; BLIND = 1; OPAQUE = 2; VALIDATED = 3;
}
message FootprintCheck {
  CheckKind      kind       = 1;   // NO_DATA_ADDED = 1, NO_DELETES_ADDED = 2,
                                   // NO_DATA_REMOVED = 3
  string         filter     = 2;   // a row filter: Iceberg's expression JSON
  PartitionScope partitions = 3;   // partitions; neither field: every file
}
message PartitionScope { repeated PartitionTuple tuples = 1; }
message PartitionTuple {
  int32 spec_id = 1;
  repeated PartitionValue values = 2;   // each field's, in order
}
message PartitionValue { bytes value = 1; }   // single-value form; absent: null
```

`footprint` is what the snapshot's producer says its commit depends on
beyond what it writes (Iceberg's `SnapshotProducer.footprint`, carried by
the `InlineSnapshot` an inline-ML producer returns): `BLIND` for a fast or
merge append that validates nothing, whose retry commits on any version of
its branch; `VALIDATED` for a merging producer (an overwrite, a row delta, a
rewrite, a delete, a dynamic partition overwrite) whose retry checks only
its `checks`: each of its validations, in its scope, and for a row filter it
deletes by or a partition it drops, that no data or delete files were added
there (the retry would delete them too); `OPAQUE` for anything else (a
commit that validates its ancestry, appends a manifest that keeps its path,
has no parent, or cherry-picks, and a merging producer that names a file to
delete, by path or as a file, that its parent lacks: it deleted nothing for
the name, where its retry on a table that has the file deletes it). A
partition value is the field's Iceberg single-value serialization, as a
manifest's partition summaries bound it. A footprint or check of a kind a
reader does not know fails the read: a reader that knew the kind might merge
the record. A snapshot whose producer the writer does not know (one with a
manifest list file) has none, and a conflict encoding that needs it judges
the record by its version (`blind-append`).

**Fields derived from the base metadata (not transmitted)**, for the
delta's k-th new snapshot (k = 1, 2, ...):

| Field                | Derivation                                        |
|----------------------|---------------------------------------------------|
| `sequence_number`    | `base.lastSequenceNumber + k` (0 for v1)          |
| `timestamp_ms`       | `delta.last_updated_ms + timestamp_delta_ms`      |
| `manifest_list`      | `manifest_list`; `inline://<snapshotId>` if it is empty |
| `schema_id`          | `base.currentSchemaId` (if field 5 absent)        |
| summary `total-*`    | the previous summary's plus what it adds, less what it removes (§"Derived counts"), unless stated or named absent |
| summary `manifests-created`, `manifests-kept` | of an inline list, its manifests by the ids they carry (§"Derived counts"), unless stated or named absent |

`base` is the table where the delta lands: the metadata the delta was
computed against, unless a conflict encoding admitted it on a later
version ("Late-bound fields"). A snapshot's time is relative to the
delta's own last-updated-ms, the commit's, which is the same wherever it
lands; adding a snapshot moves the metadata's, so resolving a later
snapshot's time against the metadata as the earlier updates left it would
get it wrong. A commit whose new snapshots are numbered otherwise, or
whose next row id is not the base's advanced by their added rows, goes in
full.

`parent_snapshot_id` is sent whenever the snapshot has a parent; absent
means it has none (a table's first snapshot, a replace's). Replay never
takes `base.currentSnapshot()`, which is wrong for staged, branch and
cherry-picked snapshots and for replaces. `added_rows` is present for
every v3+ snapshot and `first_row_id` whenever the snapshot has one, 0
included; `key_id` only for encrypted tables.

Iceberg puts `iceberg-version` in every summary, and engines add their own
entries; a snapshot keeps those of its parent's that are the same rather
than sending them (§"Summaries"), and leaves to replay the counts it derives
(§"Derived counts"). For a snapshot with a manifest list file, the record
carries that file's path.

### CompactSummary

Holds a snapshot summary, a `map<string, string>` in Iceberg, in typed
fields. Field numbers serve as an implicit key dictionary.

```protobuf
enum OperationType { APPEND = 0; OVERWRITE = 1; DELETE = 2; REPLACE = 3; }

message CompactSummary {
  OperationType      operation             = 1;
  int64              added_data_files      = 2;   // and Iceberg's other counts,
  // ...                                          //   fields 3-14 and 16-31
  repeated uint32    absent_counts         = 34;  // §"Derived counts"
  map<string,string> extra                 = 15;
  bool               inherits_parent_extra = 32;  // §"Summaries"
  repeated string    dropped_extra         = 33;
}
```

catalog.proto lists the counts: the `added-*`, `total-*`, `deleted-*` and
`removed-*` counts of files, records, sizes, delete files, deletes and DVs,
`changed-partition-count`, and the `manifests-*` and `entries-processed` counts
of manifest merges. A count is present whenever the summary states it, 0
included; the counts replay derives are stated only where the summary differs
from what replay derives (§"Derived counts"). Any other absent count is one the
summary lacks, which readers take as unknown. `operation` is omitted for
`APPEND`, the default. The `extra` map captures the other entries engines add,
and any entry the typed fields cannot hold exactly (an operation not in
`OperationType`, a count not written as a plain decimal number).

### Summaries

A snapshot's summary repeats most of its parent's extra entries: Iceberg's
`iceberg-version`, the engine's name and version, an application's ids. A
delta from a base that holds the snapshot's parent (the snapshot its
`AddSnapshot` names, not one the delta adds) sends only the extra entries that
differ from the parent's, with `inherits_parent_extra`: the summary is the
entries the record states, its derived counts, and the parent's extra entries
(those its typed fields would not hold, but derived counts) less
`dropped_extra` and those the record states. The operation is always stated. A
writer inherits where that is shorter.

Replay takes the parent's entries where the record lands, in key order, so
every replica builds the same map. A snapshot's summary never changes, so the
parent's entries are the writer's wherever the parent is. A record whose
parent the table no longer has does not apply: on a later version an expiry
may have removed it, and the record is refused (a blind one's `removal:
its parent`, any other's `concern: snapshot removal`: the concern
encodings' reads of snapshot removal, SPEC.md "Conflict Encodings"; the
merge refuses it too, `Landing.unresolved`; a false positive the writer's
retry repairs). On its
base the writer's parent is there (sealing keeps a table's version, so the
table there is as its writer read it), so a writer's record always resolves:
one on its base that names a parent the table lacks is one no writer sends,
and fails the read (`UpdateTableInlineAction.checkResolved`).

### Derived counts

Eight counts of a summary follow from the table where the record lands, and
replay derives them there: the six `total-*` counts (data files, records, file
size, delete files, equality deletes, position deletes), and, for a snapshot
with an inline list, `manifests-created` and `manifests-kept`. A record states
one only where the summary differs from what replay derives on the record's
base, and names it in `absent_counts` where the summary lacks one replay
derives there; for an append that is none of them (18 of the 32 bytes of a
small append's summary). `manifests-replaced`, the manifests the commit itself
rewrote or folded, is the writer's alone and always stated, as are a snapshot's
manifest counts where its list is a file.

- **Totals**, as `SnapshotProducer.summary` and `updateTotal` count them: each
  is the previous summary's, if it has one that parses, plus what the
  snapshot's own summary adds and less what it removes (`added-records` and
  `deleted-records`, and so on), present only if the result is 0 or more. The
  previous summary is none, every total 0, for a snapshot with no parent, and
  for the first new snapshot of a chain whose one branch the record moves
  (`SetSnapshotRef`) and the table lacks; the summary of its parent where the
  record lands for any other snapshot whose parent the table holds (empty, no
  totals, if it has none); and that parent's as replay derived it for a
  snapshot whose parent the same delta adds.
- **Manifest counts**, as `SnapshotProducer.buildManifestCountSummary` counts
  a list: `manifests-created` the manifests of the snapshot's inline list
  carrying its id, `manifests-kept` those carrying another. Replay counts them
  from the size of the parent's inline list where the record lands (0 if it
  has none), less the manifests the delta removes, with those it adds, by the
  ids the added ones carry: every manifest a list keeps from its parent was
  written by an earlier snapshot.

A writer derives each count on its base as replay would (`Landing.elide`, the
same derivation as `Landing.of`'s), and compares. A snapshot staged on a
branch the table lacks counts its totals from 0 on main's head as its parent,
where its record names no branch and replay counts from the parent: its record
states them. So does a record whose summary no `SnapshotProducer` made.

On the base, a stated derived count equal to what replay derives, or one named
absent where replay derives none, is one no writer sends: it fails the read
(`ProtoCodec.UndefinedValueException`), found as replay derives the counts,
when the record applies. `absent_counts` naming a field that is no derived
count, one twice or out of order, one the summary states, or a manifest count
of a snapshot with a list file, fails the read as the record decodes. A derived
count is never one a summary takes from its parent's extra entries
(§"Summaries"). Past its base, a record's derived counts are counted where it
lands, stated or not ("Late-bound fields").

The checkpoint is unchanged: an inline table's snapshots keep their whole
summaries (the inline-TM codecs encode them apart from `CompactSummary`),
because summaries are read without lists (history, the `snapshots` metadata
table, `Snapshot.summary()`), and a list is made only when read.

### Other Updates

```protobuf
message SetSnapshotRef {
  string  ref_name              = 1;
  fixed64 snapshot_id           = 2;
  string  ref_type              = 3;   // "branch" or "tag"
  int32   min_snapshots_to_keep = 4;   // retention fields: absent when unset
  int64   max_snapshot_age_ms   = 5;
  int64   max_ref_age_ms        = 6;
}

message RemoveSnapshots         { repeated int64 snapshot_ids = 1 [packed = false]; }
message AddSchema               { int32 schema_id = 1; int32 last_column_id = 2; bytes schema_json = 3; }
message SetCurrentSchema        { int32 schema_id = 1; }
message AddPartitionSpec        { int32 spec_id = 1; int32 last_partition_id = 2; bytes spec_json = 3; }
message SetDefaultPartitionSpec { int32 spec_id = 1; }
message AddSortOrder            { int32 order_id = 1; repeated SortField fields = 2; }
message SortField {
  int32 source_id            = 1;
  TransformKind kind         = 2;   // IDENTITY | YEAR | MONTH | DAY | HOUR | BUCKET | TRUNCATE | VOID
  int32 transform_param      = 3;   // bucket N or truncate N; omitted for non-parameterized
  SortDirection direction    = 4;   // ASC | DESC
  NullOrderKind null_order   = 5;   // NULLS_FIRST | NULLS_LAST
}
// Each enum carries an explicit *_UNSPECIFIED = 0 sentinel so the decoder
// can distinguish "missing on wire" from "valid value". See catalog.proto
// for the full enum definitions.
message SetDefaultSortOrder     { int32 order_id = 1; }
message SetTableProperties      { map<string,string> updated = 1; repeated string removed = 2; }
message SetTableLocation        { string location = 1; }
message RemoveSchemas           { repeated int32 schema_ids = 1 [packed = false]; }
message RemovePartitionSpecs    { repeated int32 spec_ids   = 1 [packed = false]; }
message SetStatistics           { bytes statistics_json = 1; }            // gzip
message RemoveStatistics        { fixed64 snapshot_id = 1; }
message SetPartitionStatistics  { bytes partition_statistics_json = 1; }  // gzip
message RemovePartitionStatistics { fixed64 snapshot_id = 1; }
```

Replay applies none of the ids `AddSchema`, `AddPartitionSpec` and
`AddSortOrder` carry (`schema_id`, `last_column_id`, `spec_id`,
`last_partition_id`, `order_id`): Iceberg's builder numbers each schema,
spec and sort order it adds (an equal one's id, else one past the last
schema or spec id the table assigned, "Schema and spec id counters"; a sort
order one past the highest) and raises the last column, partition, schema
and spec ids to the added ones'. So `computeDelta` sends in full a commit
whose new schema or spec ids, or last column, partition, schema or spec
ids, replay would derive otherwise (see "Delivery Modes"). Replay reads
`schema_id` and `spec_id` only to check them against the counters. The
builder also binds each sort order and spec it adds to the schema current
by then, the commit's, while Iceberg's metadata parser binds sort orders
other than the default unchecked: an order that names a column the commit
dropped goes in full too
(`TestCatalogRegressions$SortOrderOnAColumnDroppedInOneCommit`).

Schemas and partition specs are serialized as gzip-wrapped JSON via
Iceberg's existing parsers (`SchemaParser`, `PartitionSpecParser`). The
`schema_json` and `spec_json` byte fields hold the gzip stream directly;
the decoder gunzips before handing the bytes to the parser. Gzip is
applied unconditionally — for some payloads it is roughly a wash, but
always compressing puts a ceiling on the worst case (a wide nested
schema) which would otherwise risk pushing the append log past
`max.append.size` and triggering compaction earlier than snapshot
volume alone warrants. A typed-protobuf encoding of `Schema` and
`PartitionSpec` is not built: [errata.md](errata.md) D8 (typed protobuf for
structural types).

Sort orders are encoded structurally. The `SortField` grammar is closed
(8 transform kinds: identity, year, month, day, hour, bucket[N],
truncate[N], void; two directions; two null orders); the encoder fails
loudly if a `SortField`'s `transform.toString()` doesn't match the
grammar, so silent data loss on grammar evolution is impossible. The
1-based wire values for `kind` / `direction` / `null_order` (rather
than proto3 zero-defaults) let the decoder distinguish "missing" from
"valid value" and reject incomplete messages. The apply path
synthesizes the canonical Iceberg JSON form and hands it to
`SortOrderParser`: the order a gzip(JSON) encoding would carry, without a
JSON blob on the wire. A round-trip property test
exercises every transform kind to catch upstream Iceberg adding new
fields to `SortField`.

Statistics and partition statistics files go as Iceberg's JSON of each
(`StatisticsFileParser`, `PartitionStatisticsFileParser`: what a metadata
file holds, naming its snapshot), gzipped as schemas are. `computeDelta`
sends each file the commit's metadata has that its base lacks or has
otherwise, or that the commit's own changes set (`TableMetadata.changes()`
after its base's, as a REST client sends a transaction's), in the order the
commit's metadata lists them (the order its builder's map gave them, which
replay's builder gives them by setting them in that order), then a removal
for each snapshot whose file the commit dropped, or whose file its own
changes set or removed and its metadata lacks (a transaction that set a
snapshot's file and then removed it removes it where it lands, as Iceberg's
retry and a REST server would), unless the delta removes the snapshot,
which takes its statistics with it
(`TableMetadata.Builder.removeSnapshots`). Those of the commit's own
changes ride only on a delta that changes the table otherwise: a commit
that changes nothing else goes whole, as Iceberg commits a new version for
it, where replay of a removal of a file the table lacks changes nothing.
Replay applies them as
the builder's `setStatistics` (replacing the snapshot's file),
`removeStatistics` (nothing if the snapshot has none) and their partition
counterparts, natively on the table's fields (`NativeDelta`). A conflict
encoding takes a record with any of them as a statistics change (concern
`statistics`), as it takes a full update that changes only statistics.

`RemoveSchemas` / `RemovePartitionSpecs` are emitted by `computeDelta`
when `expireSnapshots().cleanExpiredMetadata(true)` (or a replace
transaction) prunes ids that no retained snapshot references. Without
explicit removes, the replay would carry every old schema/spec id forward
through `Builder.buildFrom(base)` and the loaded table would still expose
them. The `applyTo` for both routes through
`MetadataUpdate.RemoveSchemas` / `MetadataUpdate.RemovePartitionSpecs`
because `TableMetadata.Builder.removeSchemas` / `removeSpecs` are
package-private. A removal leaves the last schema and spec ids where they
are ("Schema and spec id counters").

**Update ordering inside a delta:** `Add → SetCurrent / SetDefault → Remove`
for both schemas and partition specs. The Builder rejects removing the
current schema id or default spec id, so a replace transaction that
swaps schemas or specs has to advance the `current` / `default` pointer
before pruning the prior one. Every manifest update (SPEC_ML) must follow
its snapshot's `AddSnapshot`: replay rejects one for a snapshot neither
in the base nor added earlier in the delta. Writers append the manifest
updates after all table metadata updates.

## Delta Application

An `UpdateTableInline` delta replays on the table's fields as replay keeps
them (`InlineTable`, `TableFields`; design.md §"Replay State"), never on a
`TableMetadata` of the whole table. `NativeDelta` applies the snapshot
updates (snapshots added and removed, refs), the properties, the statistics
and both logs field for field as `TableMetadata.Builder` computes them, its
checks included; the head updates (location, schemas, specs, sort orders,
and the removal of schemas and specs) through the builder on the table's
head alone (`TableFields.head`: no snapshots, refs, logs or statistics); and
the manifest updates to the table's manifest pool and snapshot lists
(SPEC_ML). The table metadata updates apply in passes split at the manifest
updates. `AddSnapshot` reconstructs the derived fields (sequence number,
timestamp, manifest-list path, schema when field 5 is absent) from the table
where the record lands. The table keeps its codec: a checkpoint encodes it
with the base record's.

The builder's replay is the reference:
`InlineDeltaCodec.applyDeltaWithManifests(baseBytes, baseCodec, deltaBytes,
catalogBuilder, tableId)` decodes a table's bytes with their codec, applies
the delta through `TableMetadata.Builder`, and re-encodes the result with the
base's codec. Under `fileio.catalog.replay.check` (the test suites set it),
each native apply to a table without sealed blocks is also run there, and the
two must make the same metadata, or both reject the record.

`InlineDeltaCodec.computeDelta(oldMeta, newMeta, manifestListPrefix)` diffs
two `TableMetadata` instances and produces a minimal list of `DeltaUpdate`
objects covering 17 update types: every table metadata update
(`TableMetadataUpdate` fields 1-11 and 14-19; a change of properties alone
goes by key, field 21, through `TableChange.byKey`), the commit adding the
manifest updates (fields 12-13) and exports (field 20). It returns null, and
the commit takes full mode, when it finds no update or cannot express the
change (see "Delivery Modes").

### Replay determinism

Replay must produce **byte-stable** output for repeated replays of the
same inputs, equal to the metadata the writer committed. Two properties
make this work, in the builder's replay and in `NativeDelta`'s, which
computes the same fields from the same inputs:

1. **Synthetic base location.** `TableMetadataParser.fromJson(json)` (the
   no-location overload) leaves `metadataFileLocation = null`, which makes
   `Builder.buildFrom(base).discardChanges().build()` skip
   `addPreviousFile` and drop the would-be metadata-log entry for the
   prior version. Replay gives the base the location of its version,
   `inline://<table>#<id>.<version>` (`CatalogState.Builder.inlineLocation`),
   the one a load of that version reports ("Table Loading"), so the new
   TM's `previousFiles()` history accumulates correctly and names the
   versions a reader saw. A delta replayed on the table's fields
   (`NativeDelta`, design.md §"Replay State") adds the same entry, trimmed
   to `write.metadata.previous-versions-max` as the builder trims it.
   Metadata-log entries are opaque strings, never resolved as filesystem
   paths in inline mode; only determinism is load-bearing.

2. **`lastUpdatedMillis` pin BEFORE `applyTo`.** `Builder.lastUpdatedMillis`
   starts null and `Builder.build()` defaults to
   `System.currentTimeMillis()` when unset, as does
   `SetSnapshotRefUpdate` for the `main` branch (`Builder.setRef`) when it
   stamps a new `SnapshotLogEntry` for a snapshot the builder did not add.
   Replay pins the writer's last-updated-ms, which the delta carries, on
   each builder it opens, before calling `update.applyTo(builder)`
   (`Builder.setLastUpdatedMillis`, a fork addition: SPEC_ML.md
   §"Iceberg-Core Hooks"). The run of table metadata updates up to the
   delta's first manifest update, its `AddSnapshotUpdate`s included, goes
   to one builder: Iceberg 1.12.0 logs main's move to a snapshot the same
   builder added at the snapshot's timestamp (its `addSnapshot` does not
   set last-updated-ms), so the snapshot and the ref that moves to it must
   be applied together, as the writer did.

Without the first, the replayed metadata log loses the prior version's
entry; without the second, each replay stamps the reader's clock, so
readers of one catalog file decode different metadata and none decodes
what the writer committed.

### Concurrent-replace id collisions

Schema, partition-spec, and sort-order ids are usually unique per
content, but two racing replace transactions starting from the same base
can independently assign the same id (e.g. `sortOrderId=1`) to different
content. Delta encoding can't express an in-place id swap — Builder's
`addSortOrderInternal` short-circuits on existing ids, and there's no
public `removeSortOrders` / `replaceSortOrder`. `computeDelta` detects
this at the top of the diff and returns `null`, which the commit
routes to **full mode**. Full mode serializes the new TM (on an inline
table, without the snapshots its base already holds), so the collision
resolves naturally on the next read.

For an **inline-ML** table, full mode carries the new snapshots' manifest-list
updates in its `ml_delta` payload, with the list of any inline snapshot
the table holds no inline list for, so the lists land atomically with
the TM replacement; pointer mode writes them to Avro files (see
[SPEC_ML.md](SPEC_ML.md) §"Writers in Different Modes").

### Schema and spec id counters

The fork's table metadata keeps the last schema id and the last partition
spec id it assigned (`TableMetadata.lastSchemaId`, `lastSpecId`; JSON
`last-schema-id` and `last-spec-id`, written only when above the highest id
the table has, and read as that highest when absent). Its builder numbers a
new schema or spec past the larger of its counter and the highest id the
table has, and a removal leaves the counter, so a removed schema's or
spec's id never names another: inline manifest content names the schema
its header was written with by id ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md),
MD2), and a reused id would regenerate it with the other schema's header.
An inline table carries the counters in its head (the metadata JSON every
codec keeps, so no catalog.proto field); a load passes them to the
metadata it makes, and replay keeps them in the table's fields, raised by
the builder as it applies a delta's additions (`NativeDelta`).

Replay fails the read, naming the record, on an `UpdateTableInline` of an
inline table that would undo them (`UpdateTableInlineAction.checkIdCounters`,
after the conflict encoding and the merge admitted it):

- a delta whose `AddSchema` or `AddPartitionSpec` carries an id at or
  below the table's counter where it applies, each addition raising it;
- a full update whose head's counter is below the table's, or whose head
  has a schema or spec the table lacks with an id at or below the table's
  counter;
- a full update whose head the metadata parser refuses: a counter below
  the head's highest id.

Each applies only on the version its writer read: the merge refuses a
delta that numbers a new schema, spec or sort order past its base, and a
full update is pinned. There the table is as its writer read it, and the
writer's builder numbers past the counters and carries them, so such an
update is one no writer sends: it fails the read rather than being
rejected, as values no writer sends do ([LOG.md](LOG.md#replay)). A copy of
the record landing on a later version is rejected by the encoding or the
merge first, and the counters only grow, so the verdict on each record is
the same in every reader. A pointer table's ids are its metadata file's,
which replay never reads; a writer that re-inlines one carries its
counters in the head. That writers assign these ids and replay only checks
them, where it binds the catalog's own ids, is errata D50 (writers assign
schema, spec ids).

### Late-bound fields

A delta is computed on the version of the table its writer read, its
base, and on it every field replays as the writer committed it. A
conflict encoding may admit an unpinned delta on a later version, where
commits the writer did not see have landed; replay then finalizes the
fields that depend on the base as Iceberg's retry of the operation
computes them there (`SnapshotProducer.apply` and `summary`), with
`Landing`:

- **Sequence numbers.** The delta's new snapshots are numbered after the
  landing table's last sequence number, as on the base, and a sequence
  number above `base_last_sequence_number` in a manifest one of them
  wrote (`added_snapshot_id`) moves by as much: the manifest list writer
  assigns the commit's to the manifests it wrote.
- **Row ids** (v3). A snapshot's `first_row_id`, and the `first_row_id`
  at or above `base_next_row_id` of a data manifest in its list (one it
  wrote, or one it kept that had none, written before the table's upgrade
  to v3), move by how far the landing table's next row id is past the
  base's.
- **Parent, totals and manifest counts.** The first new snapshot of a
  chain a `SetSnapshotRef` moves a branch to takes the branch's head as its
  parent (main's, for a branch the table lacks, as
  `SnapshotUtil.latestSnapshot` picks it), and its summary's `total-*`
  counts are counted from the branch's head's summary (from 0 if the
  branch is new), as `SnapshotProducer.summary` counts them, whatever the
  record states or names absent. The `manifests-created` and
  `manifests-kept` of a new snapshot with an inline list, where its
  writer's summary has them (stated, or left to replay), count the list it
  lands with (its parent's inline list there, less the manifests the delta
  removes, with those it adds), as `SnapshotProducer.buildManifestCountSummary`
  counts a list: those carrying the snapshot's id, and those carrying
  another. It is the derivation of §"Derived counts" on the table where the
  record lands, the one replay makes on its base. `manifests-replaced`
  counts the manifests the delta itself rewrote or folded, and stays the
  writer's. A snapshot with no parent (a replace's, or a table's first)
  moved onto a ref the table has where it lands starts a fresh history
  there, which `TableChange` reads as a reset (commit once:
  `TestCatalogRegressions$ReplaceIsNotAnAppend`); one moved onto a branch
  the table lacks, a table's first commit to it, takes main's head, as
  Iceberg's retry does.
- **Timestamps.** The snapshots' timestamps and the table's last-updated-ms
  are no earlier than the landing table's last-updated-ms, which keeps the
  snapshot and metadata logs in order.
- **Retention.** A branch the delta advances keeps its retention.
- **Version.** The table's version becomes the landing version plus one.

On the base each of these is the writer's value. A delta whose fields
cannot be finalized on a version (`Landing.unmergeable`) applies only on
its base, whatever the encoding: one that adds more than one snapshot to a
table that has moved (a later snapshot's manifest files name the earlier
ones' sequence numbers and row ids), numbers a new schema, spec or sort
order, removes snapshots, schemas or specs, sets a ref to a snapshot the
table no longer has, names a schema or spec it no longer has, adds a
snapshot whose id, or a manifest it wrote whose path, is in the table
already, brings sealed snapshots back, or adds a manifest another snapshot
wrote that its parent's inline list does not name (verify judges both
against the table's pool where the record lands, which holds a path only
while an inline list names it: SPEC_ML.md, AddManifestDelta;
`TestCatalogRegressions$ARecordRejectedForRestatingThePool`), has a
snapshot whose manifest list is a file and moves, advances a branch that
is gone or is a tag, re-parents a snapshot whose parent or new parent has
no inline list, or onto a branch whose history back to its parent holds a
snapshot numbered after its base's last sequence number without one (the
head an earlier copy of the record met, whose list file refused it, stays
on that history while its witness holds, where the head may have moved on
to a snapshot with an inline list:
`TestCatalogRegressions$ARecordRejectedForAHeadWithoutAnInlineList`), or
which removes a manifest the new parent does not list, adds a snapshot whose
parent has no inline list where it lands (replay builds its list on that
one, and the delta's manifests are relative to the list its writer read,
which an eviction since wrote to a file and dropped:
`TestCatalogRegressions$ParentListEvicted`), stages a snapshot (a new
snapshot that no ref the record moves reaches, its parent another new
snapshot of the record or not: its record names no branch, and Iceberg
stages on its producer's, whose head, or main's if it has none, is the
parent, its totals counted from that head:
`TestCatalogRegressions$AStagedSnapshotNamesNoBranch`), or lands on v3 from
an earlier base. Nor where the list of its snapshot where it lands (its new
parent's inline list, or its own on a table whose sequence numbers or row
ids moved) is not the list Iceberg's retry would commit: it keeps v3 data
manifests without row ids, which the retry gives ids (only a head the delta
did not see can hold one: a rollback;
`TestCatalogRegressions$RowIdsOfManifestsWrittenBeforeTheUpgrade`); it would
replace a manifest the table's pool holds with one of another first row id
(the pool's entry is every list's: design.md I3a); or its producer is not
blind, and the list keeps a delete manifest with files older than its
oldest data (the table's last sequence number and its data manifests'
with live files: one without, which the list keeps from the list it lands
on and the retry drops, holds no data file: ICEBERG_ISSUES.md C41 (dead
manifest kept stale deletes)): `MergingSnapshotProducer` drops the delete
files older than every data file it keeps from each delete manifest it
reads, every one once it removes a data file, which can drop files the
delta does not (`TestCatalogRegressions$DeleteFilesARetryDrops`). These are
what the finalization needs; whether a merge is correct is the encoding's to
judge, and it must make each of them stable where it admits.

## Configuration

A writer's settings decide only how it writes: every record names its own
form and codec, so writers with different settings share a catalog, and
readers decode by the tags on the wire. `fileio.catalog.inline` has a
writer stage table updates by the delivery modes above rather than as
metadata files (off, the writer is a pointer writer, whose commits to an
inline table move it out); `fileio.catalog.inline.tm.codec` picks the codec
of what it writes in full (`structural` or `gzip`; a delta keeps its
table's); and `fileio.catalog.inline.max.update.size` bounds one table's
update, a delta or full metadata with its manifest updates
("Delivery Modes"), beside the log's bound on a record ("Size Budget"). The
commit knobs ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)) apply to inline
records as to any. [CONFIGURATION.md](CONFIGURATION.md) lists each property
with its default.

## Commit Protocol

```
function stageCreate(mut, metadata):                   # base == null
    if inline:
        manifests = manifestUpdates(null, metadata, full=true)  # null: no inline-ML snapshot
        bytes = codec.encode(rewriteInlineSnapshotsForFullEncode(metadata))
        if size(bytes, manifests) <= maxUpdateSize
                and not restatesAManifest(null, metadata, full=true):
            mut.createTableInlineWithManifests(tableId, bytes, codec.tag(), manifests)
            return
    mut.createTable(tableId, writeUpdateMetadata(metadata))

function stageUpdate(mut, base, metadata):
    if inline:
        manifests = manifestUpdates(base, metadata, full=false)  # new snapshots' lists; SPEC_ML
        if manifests != null and restatesAManifest(base, metadata, full=false):
            mut.updateTable(tableId, writeUpdateMetadata(metadata))  # first snapshot after a v3 upgrade
            return
        if lastRead.state().isInlineTable(tableId):
            delta = computeDelta(base, metadata, prefix)   # null: inexpressible or empty
            if delta != null and size(delta + manifests) <= maxUpdateSize:
                mut.updateTableInlineDelta(tableId, encodeDelta(delta + manifests, metadata.lastUpdatedMs))
                return
        manifests = manifestUpdates(base, metadata, full=true)   # also lists the table lacks; SPEC_ML
        if manifests != null and restatesAManifest(base, metadata, full=true):
            mut.updateTable(tableId, writeUpdateMetadata(metadata))
            return
        full = codec.encode(rewriteInlineSnapshotsForFullEncode(metadata))
        if size(full, manifests) <= maxUpdateSize:
            mut.updateTableInline(tableId, full, codec.tag(), manifests)
            return
    # evict, or a writer that does not inline
    mut.updateTable(tableId, writeUpdateMetadata(metadata))

function writeUpdateMetadata(metadata):
    # A metadata file names manifest list files only (SPEC_ML)
    for each InlineSnapshot s in metadata:
        replace s with a BaseSnapshot naming writeManifestList(s.allManifests)
    return writeNewMetadataFile(metadata)
```

`doCommit` and the multi-table `commitTransaction` both stage through
these, then commit one record. The sketch leaves out what the commit
brings back from sealed blocks ("Sealed snapshot blocks"), the pages it
imports ("Pointer → Inline"), and the manifest content it holds or exports
([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md)).

The `delta` payload on `createTableInlineWithManifests` is `null` for a
create without inline-ML snapshots, and the encoded action then has no
`delta` field (see "Action Messages" above). The
`rewriteInlineSnapshotsForFullEncode` step uses
`TableMetadata.Builder.replaceSnapshots` (a fork hook: SPEC_ML.md
§"Iceberg-Core Hooks") to swap each `InlineSnapshot` (whose
`manifestListLocation()` is null) for a `BaseSnapshot` carrying
`inline://<snapshotId>`. This makes the encoded
TM uniform across both codecs: both the `gzip` and `structural` write
paths see a snapshot with a non-null sentinel `manifest-list` and emit
it verbatim, rather than falling into Iceberg's v1-embedded-manifests
branch (which would lose per-manifest `partitionSpecId` on decode).

## Table Loading

`FileIOTableOperations.loadFrom(CatalogState)` detects inline tables via
`CatalogState.isInlineTable()` and calls
`BaseMetastoreTableOperations.refreshFromMetadataLocation(syntheticLoc, null, 0, loader)`
with a loader that makes the version's metadata from what the catalog holds
of it: the table's fields (`InlineTable`), its snapshots made on first use
by default (`fileio.catalog.load.lazy`; SNAPSHOT_PAGING.md §"Loads"), or the
metadata a commit of this catalog built where it landed on the version it
read (`LogCatalog.adopted`). Loading needs no change to
`BaseMetastoreTableOperations`: its protected API takes a custom loader.

The synthetic location is `inline://<tableIdentifier>#<tableId>.<version>`
(`LogCatalog.metadataLocation`): the table version bumps on every
commit, and the table id tells apart tables that held the name in turn.
The `BaseMetastoreTableOperations.refreshFromMetadataLocation` cache
check relies on it: when the table hasn't changed, the synthetic
location matches `currentMetadataLocation`, refresh short-circuits, and
the cached `TableMetadata` instance survives. A wall-clock-based suffix would force
a reload on every refresh and break BaseTransaction's reference-equality
check (`base != underlyingOps.refresh()`). The synthetic location reaches
`FileIO` only from Iceberg's metadata tables (snapshots, history, refs,
partitions, manifests, ...), which take the length of the table's metadata
file: a table's FileIO (`InlineMetadataFileIO`) reads its current synthetic
location as a file of the stored metadata's length, which cannot be opened,
and is the catalog's FileIO otherwise.

## Rename

`Catalog.renameTable(from, to)` is a single in-place update of the
`TblEntry`'s `(namespaceId, name)` fields. The `int` table id stays put,
so every id-keyed map (`tblInlineMetadata`, `tblManifestPrefix`,
`manifestPool`, `snapshotManifests`) follows by construction — no inline
state is copied across, and no migration can leak it.

Implementation: `LogCatalog.renameTable` stages `CatalogMutation.renameTable`
on a fresh read and commits it, retrying a conflict on a fresh read
(`commitOnAFreshRead`). Pointer-mode and inline (TM, TM+ML) tables all take
the same path. The wire action is `RenameTable(id, version,
new_namespace_id, new_namespace_version | new_namespace_removals,
new_name)`, its new name binding as a create's does
(SPEC.md §"Action Verification Rules"); on apply it bumps the source and
destination namespaces' children-set versions, exactly like `DropTable` +
`CreateTable` would have, and the source namespace's removals, for the name
it frees there. Conflict semantics fall out of the design.md operation ×
operation matrix — see entry **RT'** there.

## Sealed snapshot blocks

A catalog with snapshot paging (`SetSnapshotPaging`; docs/SNAPSHOT_PAGING.md)
cuts each inline table's snapshots into blocks of B sequence numbers. After a
record that applies to a table, replay seals each block its last sequence
number passed ((k + 1) * B + W): the block's snapshots that no ref targets
leave `metadata`, their lists `snapshot_refs`, and the entries only they name
`manifest_pool`; the table keeps an entry for the block:

```protobuf
message SealedBlock {
  uint64 block = 1;  bytes digest = 2;  bytes merkle_root = 3;
  repeated fixed64 live_ids = 4;  uint32 leaves = 5;  uint32 table_version = 6;
}
```

Its page (`SnapshotPage`: the table's uuid, id and version at the sealing
record, the block, its snapshots in the structural codec's snapshot block,
their lists by index into the entries they name) is named
`snap.<table>.<table_version>.<block>.<digest>` in the log's page store, and
every replica that seals the block makes the same bytes. Replay never reads a
page; a compactor puts a root's pages before the root. A table's
`TableMetadata` is its `metadata` and the live snapshots of its pages, in
sequence order.

Sealed live ids are the table's: a new snapshot may not take one, the
snapshot log keeps naming them, and an expiry removes them from `live_ids`
(a block left with none drops, and its page is garbage). A record that needs a
sealed snapshot's content without carrying it does not apply, with reason
`sealed: ...`: a delta whose parent is sealed, a ref moved onto a sealed
snapshot, a branch's history back to a delta's parent that reaches one (on a
later version than the delta read: on its base, a transaction that appends
to main and fast-forwards a branch onto it reaches none,
`TestSnapshotPaging#aTransactionFastForwardingABranchOntoItsAppendCommits`),
a head-only full update that holds one; and a delta that adds snapshots, on
a later version than it read, where the sealing line crossed since its base
the block of the snapshots numbered after its base's last sequence number or
of a parent it does not add, though what it needed may be inline again, so
that the rejection is stable (`TestCatalogRegressions$ARecordRejectedForASealedSnapshot`);
and a delta an encoding admits on a later version than it read whose new
branch head's parent was behind the sealing line at its base and is not that
branch's head where it lands, which its base may have held sealed
(`TestCatalogRegressions$ARecordRejectedForASealedParent`;
SNAPSHOT_PAGING.md). A record may bring a sealed snapshot back inline first
(a rollback, a tag on an old snapshot, the parent of a snapshot it adds:
`TestSnapshotPaging#aTransactionCommitsOnTheSealedSnapshotItMovesARefOnto`):

```protobuf
message BroughtBack {
  fixed64 snapshot_id = 1;  uint64 block = 2;  uint32 index = 3;
  bytes leaf = 4;           // the snapshot alone, and its list's entries
  repeated bytes proof = 5; // sibling hashes up to the block's merkle_root
}
```

Replay checks the proof against `merkle_root` (the id live, the leaf naming
it), moves the snapshot inline with its list and entries, and removes it from
`live_ids`; without a valid proof the record does not apply.

## Inline ↔ Pointer Transitions

### Inline → Pointer (Eviction)

Triggered when an update fits in `fileio.catalog.inline.max.update.size`
neither as a delta nor in full, restates a pooled manifest (SPEC_ML), or
is in a record larger than the log stores ("Size Budget" below).
On eviction:

1. Write each manifest whose content the catalog holds to its file
   ([INLINE_MANIFESTS.md](INLINE_MANIFESTS.md) MD7), then each inline-ML
   snapshot's manifest list to an Avro file
   (`snap-<snapshotId>-<uuid>.avro`), and point the snapshot at it.
2. Serialize the resulting `TableMetadata` to a metadata file in the
   table's metadata directory.
3. Record the file location in an `UpdateTableLocation` action. On
   apply, the table's inline state (metadata, manifest pool, snapshot
   refs) is cleared: the table is a pointer table.

A pointer writer's commit to an inline table is the same record and
has the same effect. The table version check makes the step atomic
with the commit it carries.

The files an eviction writes (as any update or create that goes to a
metadata file writes them) have names of their own, which only its
record names. If the record never takes effect (a conflict, a rejection:
a `CleanableFailure`, or `AlreadyExistsException`), the writer's
operation hands them, once its outcome is known, to the catalog's
cleanup (`CommitCleanup`), which deletes them off the operation's
thread; Iceberg's retry writes new ones. A commit whose outcome is
unknown keeps them, since its record may have landed; a file the
cleanup could not delete is left for a GC by listing
(`TestCatalogRegressions$FailedAttemptsLeaveNoFiles`, `TestCommitCleanup`).
The cleanup never deletes a page.

### Pointer → Inline (Re-inlining)

An inline writer's next update to a pointer table is full mode if the
full metadata (with any manifest updates) fits; otherwise the table
stays a pointer table and the update writes another metadata file. The
snapshots that have manifest list files keep them. A delta never updates
a pointer table: an eviction moves the table's version, so on the version
its writer read the table is the pointer table it read, and a delta there
fails the read; on an earlier version, which its writer read inline, it
is a race the eviction won, rejected
(`TestCatalogRegressions$ADeltaOnAPointerTable`). Compaction does not
re-inline tables; `LogCatalog.reinline` does, without a data commit (the
table's current metadata, unchanged).

In a catalog that pages snapshots, the full update of a pointer table
cuts the snapshots behind the sealing line (as replay would seal them at
the table's last sequence number), but refs' targets and snapshots whose
lists the update sends inline, into blocks, and puts each block's page
before it sends the record: an *import page*, a `SnapshotPage` of the
version the record makes (its snapshots keep their list files, so it has
no pool or lists). The record holds the head with the rest of the
snapshots, and an entry per block in `imported_blocks`. Replay never reads
the pages: it takes them on the writer's word, as it takes a pointer
table's metadata file, and checks what the record shows. The blocks must
be of the version the update makes, ascending, each with live ids, none
in two blocks or in the head, and no ref may target one (else `import:
...`); a head-only update or one on an inline table carries none. It
installs them as the table's sealed blocks. A later bring-back is checked
against the importer's Merkle root, so loads and bring-backs agree. An
import whose record never lands leaves pages of a version the table
passes with its next commit, which a sweep then deletes.

### Mixed-Mode Catalogs

A catalog can contain both inline and pointer tables. The state model
supports this natively: separate maps for `tableById` (with metadata
location) and `tblInlineMetadata` (with the encoded metadata). This
enables gradual migration and per-table size-based decisions.

## Size Budget

Azure ADLS conditional append (`AppendBlock`) has a hard limit of **4 MiB**
per append operation. GCS compose and S3 multipart-upload limits are much
larger (5 GB), so Azure is the binding constraint.

```
Azure append limit:                     4,194,304 bytes
Safety margin (framing, varint, etc.):     -4,096 bytes
                                       ──────────────────
APPEND_LIMIT (per table update):        4,190,208 bytes (~4.0 MiB)
```

Approximate sizes per update:

| Scenario                       | Delta size     | Fits in 4 MiB?    |
|--------------------------------|----------------|-------------------|
| Single data commit (1 table)   | ~0.35–0.39 KB (log record, [sample/](sample/README.md)) | yes |
| 10-table multi-table txn       | ~3–4 KB (estimate) | yes           |
| Schema evolution (wide table)  | 10–20 KB       | yes               |
| Full metadata (1000 snapshots) | ~700 KB        | yes (full mode)   |
| Full metadata (6000+ snapshots)| >4 MB          | no → pointer mode |

The delta path handles >99.9% of updates.

### The record's bound

`fileio.catalog.inline.max.update.size` bounds one table's update, not a
record: a record also holds its envelope (the commit's id), every other
action of its transaction, and an update's brought-back proofs and import
entries. The bound on a record is the log's
(`Capabilities.maxRecordBytes`), and only a log that cannot replace
itself has one: on Azure Append Blobs, a segment's frame, the smaller of
a block and a 49,999th of a blob less a seal frame, less the frame's 17
bytes (4,194,370 B on a real account, whatever K: a record may land in a
segment whose installer set any K up to the blob's 50,000 blocks;
AZURE_LOG.md); on Kafka, the topic's message limit less a batch's overhead
(KAFKA_LOG.md K8); on another shared log, its record limit. `AtomicFileLog`
writes a record larger than an append stores in a replace, so a catalog on
one object has none.
Typical records are small (the benchmark's captures average about
460 B), but megabytes are plausible: a full update of an inline table
with a wide schema and a long schema history, an inline-ML delta from a
large manifest rewrite, a catalog transaction over many tables, large
table properties.

Each commit measures its record as the commit loop will
(`LogRuntime.recordBytes`: the envelope around the encoded intention,
which is what the loop compares with `LogRuntime.maxRecordBytes`, so the
two agree to the byte). While the record is over the bound,
`CatalogLog.commit` first writes the manifests whose content its inline
updates and creates hold to their files, the largest across its tables
first, and restages each update without that content
(`CatalogMutation.shedLargest`; INLINE_MANIFESTS.md MD3), as an update
that does not fit in `max.update.size` sheds them: each is one write, and
its table stays inline. Once none holds content, it sends the largest of
its inline updates and creates (by the bytes each holds inline) to a
metadata file, as an update that does not fit in `max.update.size` goes
(pointer mode, "Inline → Pointer" above), and measures again after each
step. The effective inline limit of a single-table commit is thus the
smaller of `max.update.size` and what the bound leaves of the record; a
catalog transaction keeps its smaller tables inline. A delta that a
catalog transaction built on a version of its table older than the
version its commit staged on goes last: a metadata file applies only on
the version it was built on, so its eviction fails the transaction as a
conflict (`CommitFailedException`), as the transaction's updates that
never fit inline fail on a changed table. The commit stages on the newest
read its catalog holds, often the transaction's own
(CATALOG_TRANSACTIONS.md "One read"), so a change to the table that no
read of the catalog has seen does not move its delta last: evicted, it
conflicts where it lands, and the transaction run again, on a fresh read,
lands. Its manifests go to their files like any other's, since the delta
still applies where it lands. A record
still over the bound with nothing left inline is rejected
(`RecordTooLargeException`, not retried). The files a record's
evictions wrote are deleted, by the catalog's cleanup, if it does not
land (a conflict, a rejection), and kept if its outcome is unknown; the
manifests it wrote are their producers', which clean them up as any
manifest they wrote. `LogCatalog.reinline` returns false for a record
over the bound and commits nothing. Evictions count in
`CatalogLog.CommitCounts.evicted`, manifests written in
`InlineManifests.Counts` ("shed for the record size").

A record is never fragmented over several appends. A protocol that
fragments one is not built: it waits for records over the bound to turn out
common.

## Compatibility

The format has no deployed users and no backward-compatibility goal.
`Checkpoint.min_reader_version` gates checkpoints: a reader that supports
less than the version a checkpoint names refuses it rather than skip
fields it does not know.

## Verification Rules

| Action                | Precondition                                              |
|-----------------------|-----------------------------------------------------------|
| `CreateTableInline`   | As `CreateTable`: the name binds in the namespace by the condition the record names, skipped for a late-bound namespace (SPEC.md "Action Verification Rules"); its `delta`'s lists give each manifest one entry (SPEC_ML.md) |
| `UpdateTableInline`   | The catalog's conflict encoding admits it (SPEC.md "Conflict Encodings"); under `lamport`, the table version matches; one that numbers a new schema or spec at or below the table's counter, or lowers a counter, fails the read ("Schema and spec id counters") |

`UpdateTableInline` subsumes `UpdateTableLocation` for inline tables: a
version mismatch means a concurrent writer modified the table, and unless
the encoding admits the delta there, the transaction is rejected and
retried with a refreshed catalog state.
