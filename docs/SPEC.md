# Catalog State Machine Specification

This document specifies the catalog as a state machine (`CatalogStateMachine`):
its state, the checkpoint that holds it, and the intentions (a transaction's
actions) that change it, with the rules replay verifies and applies them by.
The intention log replicates it ([LOG.md](LOG.md): the envelope, replay, the
committed set and its GC, the commit loop), on any provider: `FileIOCatalog`
keeps it in one object by default ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md):
the catalog file's layout and commits), or in a catalog object with its
records in Azure Append Blobs ([AZURE_LOG.md](AZURE_LOG.md)) or in Kafka
([KAFKA_LOG.md](KAFKA_LOG.md)), and `LogCatalog` runs on any `SharedLog`.

For inline-table extensions, see:
- [SPEC_TM.md](SPEC_TM.md) — inline table metadata (field 13 of `Checkpoint`,
  `CreateTableInline` / `UpdateTableInline` actions, `TableMetadataDelta`).
- [SPEC_ML.md](SPEC_ML.md) — inline manifest lists (fields 7, 8, 11 and 12
  of `InlineTable`, `AddManifestDelta` / `RemoveManifestDelta` updates).

For an interactive byte-level walkthrough of these structures, open
[format-explorer/index.html](format-explorer/index.html) in a browser.

## Overview

The catalog's state — namespaces, their properties, and tables with their
metadata — is a `CatalogState`. A checkpoint encodes all of it; an intention
encodes one transaction's actions, each naming the versions it depends on.
Replay applies an intention where its record lands if every action's
preconditions hold there, binding the transaction's new entities to ids as it
goes, and skips it otherwise.

The codec (`ProtoCodec`, with `InlineDeltaCodec` for table-metadata deltas)
implements protobuf wire format manually — it does not use `protoc`-generated
classes. The encoding follows standard protobuf conventions (varints, field
tags, length-delimited fields), and `catalog.proto` declares every field the
codecs write, with a type of the wire type it is written with. Tests keep the
two in step: `CatalogProto` walks every catalog file the suites write against
the schema, and `TestFormatExplorer` checks the codecs' field-number constants
against it. A protobuf tool given the `.proto` file can decode the output.
Where the bytes differ from `protoc`'s, readers `protoc` generates accept them:
a negative `int32` is a 5-byte varint, not proto3's 10-byte sign extension;
zero-valued fields are written; fields go in the order the `.proto` declares
them, which is not always field-number order (`CatalogProto` rejects a file
whose fields are out of it); and repeated numbers are packed, as proto3's
default, but where a field declares `[packed = false]` (`RemoveSnapshots`,
`RemoveSchemas`, `RemovePartitionSpecs`). Interop does not hold the other
way: `ProtoCodec`'s 32-bit varint reader decodes `protoc`'s 10-byte form only
for -1 to -8 (a ninth late-bound id, -9, reads as -1), and `protoc` omits
zero-valued fields that the decoders require, such as a `CODEC_JSON_GZIP` (0)
codec tag (see [Wire Format Details](#wire-format-details)).

## Protobuf Schema

Two schemas, one inside the other. The envelope of the checkpoint and of
each record is the intention log's, `log.proto` (package `intentlog`,
[LOG.md](LOG.md) §"The envelope"): a `LogCheckpoint` carries the log's
identity (the catalog's UUID), the committed set and, in `state`, the
catalog's `Checkpoint`; a `LogRecord` carries the transaction's id and, in
`intention`, the catalog's `Intention`, or else a GC record. The catalog's
messages are defined in `iceberg-fileio-catalog/src/main/proto/catalog.proto`,
package `iceberg.catalog`.

### Checkpoint

The state of a `LogCheckpoint`: the full materialized catalog. Every
compaction writes one: a replace of the catalog file, or a checkpoint a shared
log stores apart from its records.

```protobuf
message Checkpoint {
  // The reader version this checkpoint needs: 2 when it holds a view, else 1
  // (ProtoCodec SUPPORTED_READER_VERSION is 2). Written first; required.
  int32  min_reader_version        = 4;
  // Replay binds a transaction's late-bound ids to these, in log order.
  int32  next_namespace_id         = 2;
  int32  next_table_id             = 3;
  int32  next_view_id              = 7;   // absent until the first view; absent: 1
  // The catalog's conflict encoding, with its buckets; absent until a
  // record sets one (SetConflictEncoding), and then replay judges by
  // "lamport".
  ConflictEncoding conflict_encoding = 5;
  // How the catalog pages its inline tables' old snapshots; absent until a
  // record sets it (SetSnapshotPaging), and then nothing is paged
  // (SNAPSHOT_PAGING.md, SPEC_TM.md "Sealed snapshot blocks").
  SnapshotPaging snapshot_paging   = 6;
  repeated Namespace          namespaces             = 10;
  repeated Table              tables                 = 11;  // pointer-mode tables
  repeated NamespaceProperty  namespace_properties   = 12;
  repeated InlineTable        inline_tables          = 13;  // inline-mode tables
  repeated View               views                  = 14;  // pointer and inline views
}
```

The encoder writes `min_reader_version` before every other field, so a reader
that cannot read the checkpoint fails before decoding the rest; the decoder
fails if it is absent or exceeds `ProtoCodec.SUPPORTED_READER_VERSION`.

A table ID appears in either `tables` (pointer mode) or `inline_tables`
(inline mode), never both.

A checkpoint that holds a view says `min_reader_version` 2, so a reader of
version 1, which knows no views, refuses it rather than drop its views; one
without a view says 1.

A checkpoint is a function of the state it holds (I11): the encoder writes
`namespaces`, `tables`, `inline_tables` and `views` in order of id, and
`namespace_properties` in order of namespace id and then key; within an inline
table, `manifest_pool` in order of ordinal and `snapshot_refs` in the table's
snapshot order ([SPEC_ML.md](SPEC_ML.md)). The order of a map in memory depends
on how it was built (decoded from a checkpoint, or copied from a state and
changed), so two replicas of one state written in it would write different
checkpoints (`TestCatalogRegressions$CheckpointOrderOfMaps`). A reader fails a
checkpoint whose rows are not what the encoder writes
(`ProtoCodec.CheckpointRows`, checked as the rows come, with no second walk):
each kind by ascending id, the root's namespace row first; a
namespace after its parent, which has a lower id; a table, a view or a
property after its namespace; a name once among its parent's namespaces, and
once among its namespace's tables and views; properties by namespace id, then
key; no negative version or removals; and each id counter past every id of its
kind. A table's `conflict_state` waits for the encoding, which may come after
it.

`conflict_encoding` names how replay decides whether a table update
conflicts with what landed since its writer read the table ([Conflict
Encodings](#conflict-encodings)), and how it buckets refs and partitions
(`ConflictEncoding`, below). A reader that does not know the encoding or
its hash fails the read: its replay could differ.

### Catalog Entities

```protobuf
// Every checkpoint holds the root namespace as a row: id 0, parent 0, empty
// name. Its version orders top-level creates and drops like any parent's.
message Namespace {
  int32  id                 = 1;
  int32  version            = 2;  // its children's: each create, drop and
                                  //   rename (in or out) in it adds one
  int32  parent_id          = 3;  // 0 = root
  string name               = 4;  // single-level name, not full path
  int32  removals           = 5;  // the names it has freed (a table or a view
                                  //   dropped or renamed out of a name, a child
                                  //   dropped); only grows; absent while 0
  int32  properties_version = 6;  // its properties': each set or removed, in
                                  //   either form, adds one; absent while 0
                                  //   ("Property Changes")
}

message Table {
  int32  id                = 1;
  int32  version           = 2;
  int32  namespace_id      = 3;
  string name              = 4;
  string metadata_location = 5;
  bytes  conflict_state    = 6;   // the conflict encoding's state of the
                                  //   table, in its own layout; absent: none
}

message NamespaceProperty {
  int32  namespace_id = 1;
  string key          = 2;
  string value        = 3;
}

// A view (VIEWS.md): its own kind, with its own ids, sharing its
// namespace's names with the namespace's tables. Whole in every version.
message View {
  int32  id           = 1;
  int32  version      = 2;
  int32  namespace_id = 3;
  string name         = 4;
  oneof metadata {
    bytes  inline_metadata   = 5;   // Iceberg's view JSON, gzipped
    string metadata_location = 6;   // a view metadata file
  }
  InlineMetadataCodec codec   = 7;  // with inline_metadata, required:
                                    //   CODEC_JSON_GZIP only
  int32  identity_version     = 8;  // when it last took its name or form
                                    //   ("Property Changes"); absent while 0
}
```

For `InlineTable`, see [SPEC_TM.md](SPEC_TM.md). For views, see
[VIEWS.md](VIEWS.md) and [View Action Messages](#view-action-messages).

### Intention

The intention of a `LogRecord`: a transaction's actions. A commit appends it
in one record, whose `id` is the transaction id.

```protobuf
message Intention {
  repeated Action actions        = 3;
}

message Action {
  oneof action {
    CreateNamespace         create_namespace          = 1;
    DropNamespace           drop_namespace            = 2;
    SetNamespaceProperty    set_namespace_property    = 3;
    RemoveNamespaceProperty remove_namespace_property = 4;
    CreateTable             create_table              = 5;
    DropTable               drop_table                = 6;
    UpdateTableLocation     update_table_location     = 7;
    ReadTable               read_table                = 8;   // what a txn read
    UpdateTableInline       update_table_inline       = 9;   // see SPEC_TM
    CreateTableInline       create_table_inline       = 10;  // see SPEC_TM
    RenameTable             rename_table              = 11;
    SetConflictEncoding     set_conflict_encoding     = 12;
    SetSnapshotPaging       set_snapshot_paging       = 13;
    CreateView              create_view               = 14;  // see below
    UpdateView              update_view               = 15;
    DropView                drop_view                 = 16;
    RenameView              rename_view               = 17;
  }
}
```

Every action verifies against the state before the record, and `apply` runs
them in order. `CatalogMutation.intention()` creates namespaces first
(parents before children) and drops them last (children before parents),
after the drops and renames of tables and views: a transaction may drop every
table and view of a namespace, or rename them out of it, and then the
namespace, and each drop applies to an empty namespace.

### Pointer-Mode Action Messages

Each action carries version fields for optimistic conflict detection. A
create names its new entity by a late-bound (negative) id, `-1, -2, ...` for
namespaces and, separately, for tables and for views, in the order of their
creates; later actions of the same transaction may name it (see
[Late-Binding](#late-binding)). A `*_version` of -1 means the namespace it
names is late-bound, so there is no version to check, and a late-bound
namespace's is always -1: a concrete namespace with -1, or a late-bound one
with a version, is no pairing a writer sends and fails the read, as a
negative version below does. What a drop, rename, update or read names by id
(`DropNamespace`, `DropTable`, `RenameTable`'s table, `UpdateTableLocation`,
`ReadTable`, `UpdateTableInline`, `UpdateView`, `DropView`, `RenameView`'s
view) is never late-bound, and its `version` is the one its writer read, 0 or
more. A negative one is no version a writer reads (it would match an entry
that is gone, which is at -1 where the record lands), and the format gives it
no meaning: replay fails the read on it, naming the record, rather than
decide it one way, since a later implementation could give it one (a "force
drop", say). An operator may skip the record by its id ([LOG.md](LOG.md)
§"Replay").

An action that binds a name (`CreateNamespace`, `CreateTable`,
`CreateTableInline`, `CreateView`, and `RenameTable`'s and `RenameView`'s new
names) says what it requires of the namespace it binds the name in, in a
oneof its writer chooses (`fileio.catalog.create.condition`; each record says
which, so writers may differ), its member written even when 0:

- `*_version` (`namespace`): the namespace is at the version the writer read,
  which any change of its children moves (not of its properties);
- `*_removals` (`name`, the default): the namespace exists, its `removals` are
  those the writer read, and the name is free.

`-1` in either means the namespace is created in the same transaction
(late-bound): there is nothing of it to check. A concrete namespace with
`-1`, or a late-bound one with a version or a count, fails the read.

```protobuf
message CreateNamespace {
  int32  id             = 1;    // late-bound (negative); any other fails the read
  int32  parent_id      = 3;    // 0 = root; negative if created in this transaction
  oneof parent_condition {
    int32 parent_version  = 4;  // must match; -1 if the parent is late-bound
    int32 parent_removals = 6;  // must match, and the name free; -1 if late-bound
  }
  string name           = 5;
}

message DropNamespace {         // bumps the parent's version and removals
  int32 id      = 1;
  int32 version = 2;            // must match for commit
}

// Bumps the namespace's properties_version. Its form is its writer's
// ("Property Changes"): versioned, on the properties_version read; or by
// key, wherever the namespace exists.
message SetNamespaceProperty {
  int32  namespace_id = 1;         // negative if created in this transaction
  oneof condition {
    int32      properties_version = 2;  // must match; -1 if late-bound
    MergeByKey merge              = 5;  // an empty message
  }
  string key          = 3;
  string value        = 4;
}

message RemoveNamespaceProperty {  // as SetNamespaceProperty
  int32  namespace_id = 1;
  oneof condition {
    int32      properties_version = 2;
    MergeByKey merge              = 5;
  }
  string key          = 3;
}

message CreateTable {
  int32  id                = 1; // late-bound (negative)
  int32  namespace_id      = 3; // negative if created in this transaction
  oneof namespace_condition {
    int32 namespace_version  = 4; // must match; -1 if the namespace is late-bound
    int32 namespace_removals = 7; // must match, and the name free; -1 if late-bound
  }
  string name              = 5;
  string metadata_location = 6;
}

message DropTable {  // bumps its namespace's version and removals
  int32 id      = 1;
  int32 version = 2; // must match current; LogCatalog.dropTable retries on a
                     // fresh read when another commit changed the table, and a
                     // purge deletes the dropped version's files once it lands;
                     // a drop that keeps an inline table's files writes the
                     // version first, as a pointer table's metadata file
}

message UpdateTableLocation {
  int32  id                = 1;
  int32  version           = 2; // must match current
  string metadata_location = 3; // on apply, clears any inline state (SPEC_TM)
}

message ReadTable {
  int32 id             = 1;
  int32 version        = 2;     // version that was read
  repeated string refs = 3;     // a read witness, in name order; none: a read pin
}

// Renames a table in place — the int32 table id is stable, only
// (namespace, name) on TblEntry changes. Applies to both pointer-mode and
// inline tables (the id-keyed manifest pool / snapshot refs follow by
// construction). Its new name binds as a create's. Apply bumps the version
// of the table and of both namespaces, and the removals of the namespace it
// leaves, even when it stays in it. See SPEC_TM.md "Rename" and design.md
// "Operation × Operation Conflict Matrix" entry RT'.
message RenameTable {
  int32  id                    = 1; // source
  int32  version               = 2; // source tbl_v; must match current
  int32  new_namespace_id      = 3; // negative if created in this transaction
  oneof new_namespace_condition {
    int32 new_namespace_version  = 4; // must match; -1 if late-bound
    int32 new_namespace_removals = 6; // must match, and new_name free; -1 if late-bound
  }
  string new_name              = 5;
}

// Sets the catalog's conflict encoding and its buckets. The catalog's first
// record carries it; it applies only to a catalog with no encoding that has
// never had a table, so no record is judged under one encoding and then
// another, and only to a configuration of its encoding ("Conflict
// Encodings" below).
message SetConflictEncoding {
  ConflictEncoding encoding = 1;
}

// Also Checkpoint.conflict_encoding.
message ConflictEncoding {
  string     name              = 1;
  BucketHash bucket_hash       = 2;   // BUCKET_HASH_NONE: it buckets nothing
  uint32     ref_buckets       = 3;   // 0 under an encoding that buckets no refs
  uint32     partition_buckets = 4;   // 0 under one that buckets no partitions
}

enum BucketHash {
  BUCKET_HASH_NONE = 0;
  MURMUR3_X86_32   = 1;   // Iceberg's bucket hash (table spec, Appendix B)
}

// Sets the catalog's snapshot paging: blocks of `block` sequence numbers,
// each sealed once a table's last sequence number reaches (k + 1) * block +
// window. As SetConflictEncoding, only on a catalog without paging that has
// never had a table, so every replica seals the same blocks.
message SetSnapshotPaging {
  SnapshotPaging paging = 1;   // { uint32 block = 1; uint32 window = 2; }
}
```

Inline action messages (`CreateTableInline`, `UpdateTableInline`) and the
delta hierarchy under `TableMetadataDelta` live in [SPEC_TM.md](SPEC_TM.md);
manifest-list delta updates live in [SPEC_ML.md](SPEC_ML.md).

### View Action Messages

A view's metadata is whole in every action (VIEWS.md V2): `inline_metadata`
(Iceberg's view JSON, gzipped at the default level, its `codec` required and
`CODEC_JSON_GZIP` only) or `metadata_location`, but an `UpdateView` that
changes an inline view's properties alone ([Property
Changes](#property-changes)). An action with neither, or with another codec,
fails the read. A view action applies only on the version its writer read,
under every conflict encoding (V6), but that change of properties by key:
views keep no conflict state.

```protobuf
// Binds its name as CreateTable does, across tables and views; apply bumps
// its namespace's version.
message CreateView {
  int32 id = 1;                      // late-bound (negative)
  int32 namespace_id = 3;            // negative if created in this transaction
  oneof namespace_condition {
    int32 namespace_version  = 4;
    int32 namespace_removals = 5;
  }
  string name = 6;
  oneof metadata {
    bytes  inline_metadata   = 7;
    string metadata_location = 8;
  }
  InlineMetadataCodec codec = 9;     // with inline_metadata
}

// The view's whole next metadata: a replace, a location change; or a change
// of an inline view's properties alone, in its writer's form ("Property
// Changes").
message UpdateView {
  int32 id = 1;
  int32 version = 2;                 // must match current, but by key
  oneof metadata {
    bytes  inline_metadata   = 3;
    string metadata_location = 4;
    SetViewProperties merged_properties    = 6;  // by key
    SetViewProperties versioned_properties = 7;  // at the version read
  }
  InlineMetadataCodec codec = 5;     // with inline_metadata
}

message SetViewProperties {
  map<string,string> updated = 1;
  repeated string    removed = 2;
}

// Apply bumps its namespace's version and removals.
message DropView {
  int32 id = 1;
  int32 version = 2;
}

// As RenameTable, across tables and views; apply bumps the view's version,
// both namespaces' versions, and the removals of the namespace it leaves.
message RenameView {
  int32 id = 1;
  int32 version = 2;
  int32 new_namespace_id = 3;
  oneof new_namespace_condition {
    int32 new_namespace_version  = 4;
    int32 new_namespace_removals = 6;
  }
  string new_name = 5;
}
```

## Worked examples

Two end-to-end layouts of a catalog file ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)),
a checkpoint and the records after it. `framed<M>` is a frame: a varint length,
the message `M` and its 20-byte trailer (the object's incarnation, the frame's
offset and a CRC32C; ATOMIC_FILE_LOG.md §"Layout"). The RFC frames are
schematic (see the caveat under that section); a protobuf body's internal
fields are listed in the grammar rather than placed at fixed offsets. With the
default retention, every replace writes a GC record between its checkpoint
and its own record; here it drops nothing.

### Create a namespace and a table

The file `FileIOCatalog.initialize` creates, then `createNamespace("db")` and
`createTable("db.t")`, shown *before* compaction so the appended records are
visible (the format explorer's `empty-bootstrap` and
`txn-multi-action-with-late-bind` scenarios walk the bytes of records like
these):

```abnf
file       = header checkpoint gc record-1 record-2 record-3
checkpoint = framed<LogCheckpoint{ min_reader_version=1, log_id=…,
               state=Checkpoint{ min_reader_version=1,
                 next_namespace_id=1, next_table_id=1,
                 Namespace{id=0, version=0, parent_id=0, name=""} } }>   ; empty
gc         = framed<LogRecord{ advance_horizon=AdvanceHorizon{
               watermark_ms=now - retention } }>                         ; drops nothing
record-1   = framed<LogRecord{ id=…, intention=Intention{
               SetConflictEncoding(encoding=ConflictEncoding{
                 name="partition-vector", bucket_hash=MURMUR3_X86_32,
                 ref_buckets=16, partition_buckets=64}),
               SetSnapshotPaging(paging=SnapshotPaging{
                 block=256, window=1024}) } }>                           ; the settings
record-2   = framed<LogRecord{ id=…, intention=Intention{
               CreateNamespace(id=-1, parent_id=0, parent_removals=0,
                               name="db") } }>
record-3   = framed<LogRecord{ id=…, intention=Intention{
               CreateTable(id=-1, namespace_id=1, namespace_removals=0,
                           name="t", metadata_location="…/meta-A.json") } }>
```

`FileIOCatalog.initialize` creates the file with a replace of the absent
object ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md) §"Commits on one object"): a
checkpoint holding only the root row, a GC record, then the bootstrap
record, whose id joins the committed set like any other. It sets the
catalog's conflict encoding (`fileio.catalog.conflict.encoding`) with its
buckets and their hash (`fileio.catalog.conflict.ref.buckets`,
`.partition.buckets`, `.bucket.hash`; 0 and `BUCKET_HASH_NONE` for what the
encoding does not bucket), and its snapshot paging
(`fileio.catalog.snapshot.block` and `.window`; a log without a page store
pages nothing, and its bootstrap record carries no `SetSnapshotPaging`), here
at their defaults ([CONFIGURATION.md](CONFIGURATION.md)). Replay binds record
2's namespace -1 to `next_namespace_id`, 1, gives it version 1, and bumps the
root to version 1; `parent_removals` is the root's removals when the writer
read it, and the record applies while they are unchanged and no top-level
namespace is named `db`. Record 3's writer read `db` as id 1 with no name
freed in it; replay binds the table -1 to id 1 and bumps `db` to version 2.
Created in one transaction, the two actions would share one record, the
`CreateTable` naming the namespace by its late-bound id (`namespace_id=-1,
namespace_removals=-1`). A writer with `fileio.catalog.create.condition`
`namespace` sends `parent_version=0` and `namespace_version=1` in their place.

<!-- protocol "Magic = LCAT:32,Format Version = 3:32,CP Length (varint):16,Checkpoint - empty (root row; next ids 1):48,Trailer (20 bytes):32,GC Length (varint):16,GC record - AdvanceHorizon (drops nothing):48,Trailer (20 bytes):32,Rec1 Length (varint):16,Record 1 - SetConflictEncoding, SetSnapshotPaging:48,Trailer (20 bytes):32,Rec2 Length (varint):16,Record 2 - CreateNamespace (id=-1 db):48,Trailer (20 bytes):32,Rec3 Length (varint):16,Record 3 - CreateTable (id=-1 ns=1 t):48,Trailer (20 bytes):32" -->
```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          Magic = LCAT                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Format Version = 3                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       CP Length (varint)      |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|           Checkpoint - empty (root row; next ids 1)           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       GC Length (varint)      |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|           GC record - AdvanceHorizon (drops nothing)          |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      Rec1 Length (varint)     |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|       Record 1 - SetConflictEncoding, SetSnapshotPaging       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      Rec2 Length (varint)     |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|             Record 2 - CreateNamespace (id=-1 db)             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      Rec3 Length (varint)     |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|             Record 3 - CreateTable (id=-1 ns=1 t)             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

A commit that replaces the file next, say an `UpdateTableLocation` of `t`,
writes a checkpoint of the replayed state, a GC record, and its own record:

```
checkpoint: log_id   committed: the ids of records 1-3
            state: min_reader_version=1  next_ns_id=2  next_tbl_id=2
              conflict_encoding: partition-vector, MURMUR3_X86_32, 16, 64
              snapshot_paging: block 256, window 1024
              Namespace{ id=0  v=1  parent=0  "" }     ; root, bumped by the create of db
              Namespace{ id=1  v=2  parent=0  "db" }   ; bumped by the create of t
              Table{ id=1  v=1  ns=1  "t" -> …/meta-A.json }
gc        : advance_horizon: watermark_ms = now - retention, below this record's id
record 1  : id   intention: UpdateTableLocation(id=1, version=1,
                                                metadata_location="…/meta-B.json")
```

The checkpoint holds the committed set exactly as replay reached it (I11);
the GC record after it drops the ids at or below its watermark. Replay
verifies and applies record 1 on top of the checkpoint, as it would an
append, leaving `t` at version 2.

### Multi-table transaction

Four tables already in the checkpoint; one atomic `CatalogTransaction` appends a
single record whose four `UpdateTableLocation` actions each match the table's
current version and advance it by one:

```abnf
file       = header checkpoint record-1
checkpoint = framed<LogCheckpoint{ …, state=Checkpoint{ …, next_table_id=5,
               Table{id=1,version=3,name="a"}, Table{id=2,version=5,name="b"},
               Table{id=3,version=2,name="c"}, Table{id=4,version=7,name="d"} } }>
record-1   = framed<LogRecord{ id=…, intention=Intention{
               UpdateTableLocation(id=1, version=3, metadata_location="…/a-4.json"),
               UpdateTableLocation(id=2, version=5, metadata_location="…/b-6.json"),
               UpdateTableLocation(id=3, version=2, metadata_location="…/c-3.json"),
               UpdateTableLocation(id=4, version=7, metadata_location="…/d-8.json") } }>
```

<!-- protocol "Magic = LCAT:32,Format Version = 3:32,CP Length (varint):16,Checkpoint - Tables a(v3) b(v5) c(v2) d(v7):48,Trailer (20 bytes):32,Record Length (varint):16,Record - 4x UpdateTableLocation bumps a-d:48,Trailer (20 bytes):32" -->
```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          Magic = LCAT                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Format Version = 3                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       CP Length (varint)      |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|          Checkpoint - Tables a(v3) b(v5) c(v2) d(v7)          |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|     Record Length (varint)    |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|           Record - 4x UpdateTableLocation bumps a-d           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trailer (20 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

Applying the record advances all four versions together (optimistic concurrency —
each action's `version` must match the current table version, else the commit is
rejected):

```
              before        after
  table a       v3    ->      v4
  table b       v5    ->      v6
  table c       v2    ->      v3
  table d       v7    ->      v8
```

## Wire Format Details

The codecs use standard protobuf encoding:

- **Field tag** = `(field_number << 3) | wire_type`
- **Wire type 0** (varint): `int32`, `int64`, `uint32`, `uint64`, `bool`,
  enums, and `sint64`
- **Wire type 1** (fixed64): snapshot IDs (but `RemoveSnapshots` and
  `UpdateTableInline.removed_snapshot_ids`, varints) and the envelope's
  timestamps (log.proto: `highest_dropped_timestamp_ms`, `floor_ms`,
  `max_timestamp_ms`, `watermark_ms`, `retired_at_ms`)
- **Wire type 2** (length-delimited): `string`, `bytes`, nested messages
- **Wire type 5** (fixed32): only `TableMetadataDelta.manifest_prefix_digest`
  (SPEC_TM, the CRC32 of the manifest prefix it was built with)

Varints use the standard protobuf unsigned encoding (7 bits per byte, MSB
continuation). `int32` and `int64` are not zigzag-encoded: a negative `int32`
(a late-bound ID, or a version of -1) is written as the 5-byte varint of its
32-bit two's complement. The one `sint64`, `AddSnapshot.timestamp_delta_ms`
(SPEC_TM), is zigzag-encoded.

Unlike proto3, `ProtoCodec` writes the fields of the catalog entities and
actions unconditionally, zero and empty values included (an id or version of
0, the root's `parent_id = 0`, an empty string such as the root's name).
Optional fields are written only when present: the envelope's `committed`
(omitted by `LogEnvelope` when the set is empty with no horizon),
`highest_dropped_timestamp_ms` (omitted when 0), the one case of
`UpdateTableInline`'s payload, and the optional inline fields SPEC_TM and
SPEC_ML describe. Some fields are omitted at their default:
`Checkpoint.next_view_id` while it is 1 (no view was ever created),
`conflict_state` while every stamp is 0, `CompactSummary.operation` for an
append and its derived counts where replay derives them as the summary has
them ([SPEC_TM.md](SPEC_TM.md) §"Derived counts"),
`PartitionFieldSummaryEntry.contains_null` and `contains_nan` when false, and
the zero scalars of the envelope's `PageOut`, `InstallSegment`,
`RetiredSegment` and `CommittedPage` (log.proto). `ManifestFileEntry` omits
zero or null counts, a zero spec id or sequence number, and the content of a
data manifest. A decoder takes an absent scalar as zero or empty, but some
fields are required, and their absence fails the read:
`LogCheckpoint.min_reader_version`, `log_id` and `state`,
`Checkpoint.min_reader_version`, a `LogRecord`'s body and, with an intention,
its id, every inline-metadata codec tag (`InlineTable.metadata_codec`,
`CreateTableInline.metadata_codec`, and
`UpdateTableInline.full_metadata_codec` with `full_metadata`; 0 included),
and `TableMetadataDelta.last_updated_ms`.

## Replay

The log replays each record ([LOG.md](LOG.md) §"Replay"): it skips a record
whose id the committed set holds or that is at or below its GC horizon or its
floor (COMMITTED_PAGING.md), and fails the read on one whose id is not a
UUIDv7; it decodes the rest with `CatalogStateMachine`, and applies an
intention if `CatalogIntention.verify` accepts it on the state the record
lands on ([Action Verification Rules](#action-verification-rules)), binding
its late-bound ids ([Late-Binding](#late-binding)). A record that fails
verification is skipped silently, not an error: concurrent writers append
transactions that conflict, and the one that lands second has no effect.

An `UpdateTableInline` delta applies to the table's fields as replay keeps
them (`NativeDelta`, which computes what Iceberg's `TableMetadata.Builder`
would; design.md §"Replay State"), its manifest updates to the table's pool
and lists. The replay must be byte-stable so that every reader of the same
records rebuilds the same metadata, whatever its clock — see
[SPEC_TM.md](SPEC_TM.md) §"Replay determinism" for the two pinning rules.

## Conflict Encodings

A table action's precondition is decided by the catalog's conflict
encoding (`ConflictEncoding`), which the bootstrap record sets
(`SetConflictEncoding`) and every checkpoint keeps (`conflict_encoding`).
An encoding takes a table action of a record (`TableAction`: the table,
the version its writer read, and its payload, decoded once), extracts a
conflict witness from it, and validates the witness against the table
where the record lands (`ReplayView`) and against what the encoding keeps
of the table (`EncodingState`, in `Table.conflict_state` /
`InlineTable.conflict_state`). `lamport` is the Lamport clock: an action
applies only on the version its writer read. The other encodings separate a
table's concerns, so that replay applies a commit Iceberg's retry would have
repaired, merged onto the commits that landed first. `partition-vector`, the
default, judges a record by a fixed set of stamps; `manifest-window` merges
the most, by walking each record's window in every reader's replay (design.md
§"The same table, per conflict encoding").

- `UpdateTableInline`, `UpdateTableLocation` and `ReadTable` verify through
  the encoding (`ConflictEncodings.admits`); their applies, and a rename's,
  let it observe the change. Namespace actions, creates, drops and renames
  keep their own version checks.
- Whatever the encoding, an action applies on a version of its table other
  than the one its writer read only if it is an unpinned inline delta
  whose late-bound fields can be finalized there ([SPEC_TM.md](SPEC_TM.md)
  §"Late-bound fields"), or a read witness, which changes nothing
  ([Commits](#commits)). A metadata location, full metadata, a read pin
  and a pinned update (one Iceberg commits once, or a catalog transaction's
  update of a table that is not an inline delta: errata D12 (other txn
  updates pin version)) apply only on that version.
- A read witness reads the stamps of every change to the refs it read: a
  commit to one, and any other move (`ref: advanced`, `ref: reset`), and
  of every schema change (`concern: schema`: a branch's scan reads with
  the table's current schema, which a rename, a drop and re-add or a type
  promotion changes without moving the branch), under `concern-vector`
  and the encodings built on it; anything but a property change under
  `lamport-minus-properties`, which stamps no refs; the version under
  `lamport`. A change an encoding does not see into (a
  pointer table's, an eviction, a rename) stamps everything, so a witness
  holds over it only where the version does.
- The table's version becomes its version where the record lands, plus
  one.
- An encoding is deterministic (S1), stable (S2: a rejection stays a
  rejection, guarded by evidence that only accumulates in its state), and
  total (it never throws); it coarsens to the Lamport witness where it
  cannot see more, and admits only what merges exactly. Each encoding's
  test extends `ConflictEncodingContract`, and `TestRebaseProperties`
  checks that a record it admits on a changed table is what Iceberg's retry
  of the operation commits there.

The encodings:

| Encoding | Witness | State (`conflict_state`) | Admits beyond Lamport |
|---|---|---|---|
| `lamport` | the version read | none | nothing |
| `lamport-minus-properties` | the version read, and whether the record touches properties | one stamp: the version at which anything other than properties last changed | a record that does not touch properties, on a table whose properties alone changed |
| `concern-vector` | the concerns the record reads, and the branches it advances (for a blind data commit, where snapshots were removed since its base, its parents and the snapshots added since); for an expiry, snapshot removal and every ref's resets | 6 + 3 × `ref_buckets` stamps (54 at the default 16): the version at which each concern a witness reads last changed (properties, schema, specs, sort orders, the table itself, snapshot removal; not statistics, which no witness reads), and for each bucket of ref names, the version at which a ref in it last advanced, was last reset, and last dropped manifests | a commit racing property, statistics or sort-order changes, or commits and refs on other branches; an expiry racing commits that add snapshots |
| `blind-append` | as `concern-vector`; for a blind record (every new snapshot's producer `BLIND`), no base version: its branch not reset (nor, if it merged manifests, dropping manifests), its parent and the snapshots added since its base not removed, specs and the table unchanged, and in v3 no delete files added in its partitions | `concern-vector`'s and `partition_buckets` more (118 at the defaults, 16 and 64): for each partition bucket, the version at which delete files were last added there | concurrent appends to one branch (streaming ingest), each merged onto the one before |
| `partition-vector` | as `blind-append`; for a validated record (every new snapshot's producer `VALIDATED` or `BLIND`, on one branch), no base version: blind-append's guards (but no snapshots removed since its base) and the schema, and for each of its checks, no change of the check's kind in the partition buckets its scope covers | `concern-vector`'s and 3 × `partition_buckets` more (246 at the defaults): for each partition bucket, the version at which delete files were last added, data files added, and data files removed there | as `blind-append`, and overwrites, row deltas (MERGE, UPDATE, DELETE), deletes, rewrites (compaction) and dynamic overwrites racing commits in other partitions, or commits their checks do not read (a compaction racing appends) |
| `manifest-window` | as `concern-vector`; for a blind or validated record of one snapshot on one branch: blind-append's guards (and, if validated, the schema and no snapshots removed since its base), and its checks, judged against each manifest written by the snapshots from its parent to its branch's head where it lands | `concern-vector`'s (54 at the default 16 ref buckets) | as `partition-vector`, and a check whose scope buckets cannot name (a range filter), and commits on other branches |

The concern encodings (`ConcernEncoding`) keep the Lamport witness for what
Iceberg commits once: a schema or partition-spec update, or a ref change
through `manageSnapshots`. Its writer pins such an update
(`UpdateTableInline.pinned`), from the commit's own updates
(`TableMetadata.changes()`, a table transaction's all together:
`LogCatalog.commitsOnce`), and `TableChange` derives the same from the delta
(a ref moved to a snapshot the record does not add, or given new retention,
or a ref the table has moved to a new snapshot that starts a fresh history: a
replace), as far as the delta shows it: the delta carries what the commit
changed in the end, so a table transaction whose schema or spec updates
cancelled (a partition field added back, as a spec the table has, and removed
again) leaves none, and replay merges what it changed where Iceberg's retry
refuses those updates; only its writer's pin keeps Iceberg's rule there. One
that left a last id above what replay derives goes as full metadata, which
keeps the Lamport witness.
Under `concern-vector` a data commit (one that adds snapshots)
reads the table, schema and specs, and each branch it advances (main, for a
snapshot it stages). Every encoding that merges also reads main's resets for
a commit to another branch whose chain lands off the snapshot its writer
built it on (`TableChange.landsOffItsParent`): the branch absent where it
lands, whose chain then lands on main's head as Iceberg's retry starts a
branch the table lacks, or its head there not the chain's parent. What the
merge reads of main's head there (an inline list, and one for each snapshot
since the record's base back to its parent, `Landing`; `manifest-window`'s
window) holds on a later version while main only advances, not across a reset
of main, from whose new head a copy of a record refused on the old one would
pass (`TestCatalogRegressions$ARecordOnABranchTheTableLacks`); and a record
does not say whether its branch was there at its base, so a branch present
but moved since may have been created since on main's head, after such a
reset. The condition changes over later versions only by the branch's own
reset, which the commit reads, so a rejection stays one (S2). A branch whose
head is still the chain's parent reads nothing of main; a new branch's first
commit past main's advances merges onto main's head. A change of properties
alone by key reads the table itself, and the schema if it sets a column's
metrics mode ([Property Changes](#property-changes)); a versioned one, and a
property change with other changes, reads properties (and the schema, for a
column's metrics mode), a location change the table, a sort-order change the
sort orders and schema. Of snapshot removal, a blind data commit (every new
snapshot's producer `BLIND`: its retry validates nothing), under every
encoding that merges or stamps concerns, reads only what it builds on: where
the removal stamp moved since its base, its parents (the snapshots its new
ones were built on, that it does not add) must still be in the table, inline
or sealed, and so must every snapshot the table numbered after its base's
last sequence number, none of them behind the sealing line
(`ConcernEncoding.Kept`). A parent's list is what its delta is a change of. A
snapshot added since its base may be its own retry's: Iceberg's producers
keep a snapshot's id and its new manifests across retries, so a copy of a
record rejected where it landed, judged once its retry's snapshot was
removed, would add that snapshot and its files a second time. An expiry of
older snapshots, the commit's parent kept, removes none of these, so a blind
commit lands after it. Both are lookups in the table where the record lands:
the parents by id, and the snapshots since its base among its newest (a table
numbers its snapshots in the order it adds them, one apart). A removed
snapshot never returns, and the last sequence number and the sealing line
only grow, so a rejection stays one (S2). Any other data commit reads any
removal since its base. A validated one's retry validates the history from
the snapshot its caller named (`validateFromSnapshot`), which may be older
than its parent, or, none named, from the table's first snapshot (a row
delta's deletion vectors), and fails where an expiry since removed one there
(`Cannot determine history`), which its record does not say; an opaque one's
may read any snapshot (a cherry-pick's source). So does a blind one on a
table without sequence numbers (v1), which has no snapshots since its base to
look up. An expiry (a delta that removes snapshots, none a ref names on the
table it lands on, and changes nothing else) reads the table, schema, specs
and snapshot removal, and the reset stamp of every ref bucket: it lands after
commits that only add snapshots and move branches to them, on any branch, and
removes the snapshots it chose on the table it read (`Landing` skips those
already gone). Iceberg's retry would choose again on the table it lands on (a
retained count counts the new snapshots), so the merge is a different
serialization of the same history: the expiry ran first, its record applied
after the commits that beat it. A reset since (a ref created on a snapshot
the table had, a rollback, a fast-forward, a ref's removal) may have named
one of them, and a rejection must stay one on every later version (S2), so
any reset fails it, whether or not the ref names one now. Its writer's file
cleanup compares the table it read with a refresh after the commit, as
Iceberg's `RemoveSnapshots` does after a REST server applied its removal to
newer metadata: it reads the manifest lists of every snapshot there, the
commits' since included, and cleans incrementally only if every snapshot it
removed and every snapshot left is on main's history. So another removal
since fails it: the cleanup would take that removal's snapshots for the
expiry's own and delete the files it kept
(`TestCatalogRegressions$AnExpiryAfterAnotherExpiry`); Iceberg's retry cleans
up from a fresh read. Writers with `fileio.catalog.expiry.merge` off pin
their expiries (an ablation). An applied delta stamps the concerns its
updates change; full metadata stamps what changed if only properties or
statistics did, and every stamp otherwise; a metadata location or a rename
stamps every one. A stamp is a table version, so it only grows
(`ConcernStamps`).

A concern encoding keeps only the stamps its witnesses read, its layout
(`ConcernStamps.Layout`, the table's State column above): a change stamps
nothing where the layout keeps no stamp, and a witness that read one would
be judged by a stamp no change moves, so reading one throws
(`IllegalStateException`), a programming error rather than an admission.
`ConflictEncodingContract` checks that every witness it draws reads only
stamps its encoding keeps. `conflict_state` holds the layout's stamps as one
packed field (`repeated uint32 stamps = 1`: a tag, a length, a varint each)
in the layout's order: the concerns (`lamport-minus-properties`' one; the
others' six, in the table's order), then each kind of change to a ref the
layout keeps (advanced, reset, dropped manifests) for every ref bucket, then
each kind of change to a partition it keeps (delete files added, data files
added, data files removed) for every partition bucket. It is absent while
every stamp is 0, and a decode fails unless it holds as many stamps as the
layout keeps. At the default buckets, a table at versions below 128 takes 3
bytes under `lamport-minus-properties`, 56 under `concern-vector` and
`manifest-window`, 120 under `blind-append` and 249 under
`partition-vector` (catalog.proto `Table.conflict_state`).

Refs and partitions are hashed into buckets by the hash and the counts the
catalog's first record names with its encoding (`ConflictEncoding`), which
its checkpoints keep, so a reader takes them from the log, not from its
code. `MURMUR3_X86_32` is Iceberg's bucket hash, Murmur3 x86 32-bit with
seed 0 (the table spec's Appendix B; `BucketUtil`). A ref's bucket of n is
`(murmur3(utf8(name)) & 0x7fffffff) % n`, Iceberg's `bucket[n]` of the name
as a string. A partition's is the same over its spec id (4 bytes,
little-endian) followed by, for each value, its length (4 bytes,
little-endian) and its single-value serialization (`BucketHash`); an
unpartitioned spec's data files hash the spec id alone. A partition with a
null value, a manifest whose files may span partitions, and an
unpartitioned spec's delete files are in every bucket (`PartitionKey`). The
creating writer sends its properties' counts and hash
(`fileio.catalog.conflict.ref.buckets`, `.partition.buckets`,
`.bucket.hash`), and 0 buckets and `BUCKET_HASH_NONE` for what its encoding
does not bucket: refs under all but `lamport` and `lamport-minus-properties`,
partitions under `blind-append` and `partition-vector`. The record applies
only to a configuration of its encoding, each kind it buckets in 1 to 4,096
buckets with a hash and nothing else; another fails the read. A later hash
is a new `BucketHash` value. Refs or partitions that share a bucket conflict
where apart they would not: a false positive, never a false merge.

A validated record's checks are its producer's (`Footprint`, carried with
each new snapshot, [SPEC_TM.md](SPEC_TM.md)): each says that no commit
since its parent added data files, added delete files, or removed data
files in a scope (every file; a row filter; partitions), the checks its
retry's validation would make and, for a filter it deletes by or the
partitions it drops, the files its retry would delete afresh. A producer
that names a file to delete (by path, or as a data or delete file) that
its parent lacks says it is opaque: it deleted nothing for that name, where
its retry, on a table that has the file, deletes it, and no check tells
whether a commit since added it (replay judges by stamps and manifests'
summaries, never by path). So the record is judged as `concern-vector`
judges it, and lands only where its branch has not moved. A file it named
and found needs no check: a commit since that removed it rewrote the
manifest the record removes, which must be in the branch's head (below).
Every commit's files count, whatever its operation and branch under
`partition-vector`, and whatever its operation under `manifest-window`:
Iceberg's validations skip some operations (a compaction's new files are
not data added), so both admit fewer than Iceberg's retry would, never more.
`partition-vector` stamps a manifest's files in the bucket of its partition
summaries (a partition's spec and values, hashed), or in every bucket if it
spans partitions or holds an unpartitioned spec's delete files; a commit
whose snapshot has a manifest-list file (a writer that does not inline
lists) sends no manifests, and stamps every bucket
(`TestCatalogRegressions$AValidatedOverwritePastAListFileWritersAppend`). It
reads, for a filter, the buckets of the partitions its inclusive projection onto
each spec names by equality (every bucket for a range). `manifest-window`
keeps no partition stamps: it walks its branch from the head where it
lands back to the record's parent and reads each manifest those snapshots
wrote, by content, counts and partition summaries (a filter through
Iceberg's `ManifestEvaluator`); a window it cannot see (a snapshot without
an inline list, or longer than 1000 snapshots) conflicts. A validated
record's removed manifests must be in its branch's head where it lands
(`Landing.unmergeable`). In v3 both also read the delete files added since
in the partitions of the data files a validated record removes (Iceberg's
retry drops the deletion vectors of the files it removes), as blind-append
reads those in the partitions a record adds files to.

A rejected table action explains itself (`ConflictEncodings.rejection`,
called only on a rejection): `table: gone`; `whole: <why>` where the witness
is the table's version (`lamport`, `removes snapshots`, `removes a snapshot a
ref names`, `commit once: a schema change`, `pinned (a catalog transaction's
table)`, `pinned: an expiry (fileio.catalog.expiry.merge off)`, `a read pin`,
`full metadata`, `a pointer table`, ...); the first stamp it reads that moved
(`concern: <concern>`, `ref: <advanced | reset | dropped manifests>`, `ref:
reset (any ref)` for an expiry, `partition: <kind>`); `removal: its parent`
or `removal: a snapshot added since its base` where a removal since took what
a blind record builds on, or `sealed: a snapshot added since its base` where
the sealing line has passed one (the other `sealed: ...` reasons are
[SPEC_TM.md](SPEC_TM.md) §"Sealed snapshot blocks"); `window: <why>` for
`manifest-window`'s walk; or `merge: <Landing's reason>` for a record the
encoding admitted that cannot merge where it lands (a delta on its base that
names what the table lacks there fails the read instead). Other actions say
what of their own check failed: `namespace: version` or `table: version` (the
version they read moved), `namespace: properties`, `namespace: gone`, `table:
gone`, a binding's `name: taken`, `name: a name freed since`, `name:
namespace gone` (the conditions of a name, [Pointer-Mode Action
Messages](#pointer-mode-action-messages)), `view: version`, `view: gone`,
`view: in a metadata file`, `view: renamed or moved` ([Property
Changes](#property-changes)), `encoding: already set`, `encoding: the catalog
has had tables`, `paging: already set`, `paging: the catalog has had tables`.
No code branches on a reason: a writer's exception comes from the state its
commit lost to. Writers count their conflicts by reason
(`CatalogLog.CommitCounts.conflictReasons`), and a replay of a log can count
its rejected records the same way (LOG.md §"Replay");
`TestConflictAttribution` races one commit ahead of another for each kind.

## Property Changes

A change of an entity's properties alone (keys set and keys removed, nothing
else) of a namespace, a view or an inline table carries the keys it sets,
with their values, and the keys it removes, in one of two forms, its writer's
choice (`fileio.catalog.property.merge`). Each record says which form it was
sent in, so writers with different settings share a catalog, and replay
judges each record by its own form:

- **Versioned** (the default): it applies only where the entity's
  properties are as its writer read them. Any property change since, of any
  key and in either form, rejects it, and Iceberg's retry of the update (or
  the catalog's own retry of a namespace's, on a fresh read) applies it
  again on the properties as they are. A change that read the properties to
  decide on itself (set a key from another's value, say) never lands on
  properties it did not read.
- **By key** (`merge`): it applies on the entity as it is where it lands,
  after any change since that leaves the entity itself alone (its name, the
  form of its metadata). It commutes with every change of other keys; two
  changes of one key apply in log order, and the later one's value stands
  (last writer wins).

A table's pinned update (one Iceberg commits once, or a catalog
transaction's that must find the table as it read it:
[Conflict Encodings](#conflict-encodings)) goes versioned whatever its
writer's setting: it applies only on the version its writer read, and
replay refuses a pinned change by key. A table transaction whose schema or
spec updates cancelled (a spec moved away and back) and that set properties
leaves a delta of properties alone, pinned.

Both forms move the same counters (a namespace's `properties_version`, a
view's version, a table's properties concern and version), so a versioned
change fails after a change by key since, and a change by key ignores a
versioned one. A record of either form names the keys alone: neither resends
an entity's metadata.

By key is what Iceberg's own retry of the change commits on a fresh base, so
admitting the record keeps design.md's I12:

- Iceberg's `PropertiesUpdate`, for tables and views, refreshes on a
  conflict and applies its sets and removals again
  (`TableMetadata.replaceProperties`, `ViewMetadata.Builder`).
- `SupportsNamespaces.setProperties` and `removeProperties` take the keys
  whole. JDBC runs them as one database transaction, retried on a fresh read
  (C33 (JDBC property set races)).
- A REST server applies a table's or a view's `SetProperties` and
  `RemoveProperties` to its current metadata, with no requirement but the
  uuid (Polaris), which is the same.

Versioned is the default because it is the stricter of the two: a change
lands only on what its writer read. By key is for a catalog compared with
Polaris and JDBC (catalog-bench's w3, Polaris' read and update workload, set
it: catalog-bench docs/DESIGN.md), and for contention on one entity's
properties. Versioned, w3 at 10 times its rate is bound by its writers' pool:
a flight recording (catalog-bench `results/hs0-w3m-96`, `jfr-locks.txt`)
found about 58 of 128 writers asleep in retry backoff at any moment: view
property updates 5,731 thread-seconds (15.7k sleeps of 366 ms on average,
Iceberg's view commit retries), namespace properties 997, table properties
213. At that rate 19% of view property updates and 7% of namespace property
updates failed outright.

### Which keys a record names

The same in both forms:

- **A namespace's:** every key the caller passed to `setProperties` or
  `removeProperties`. A key set to the value it has is set again. A
  catalog transaction that also drops the namespace names none: its drop,
  on the namespace's version, is all its record says of the namespace.
- **A view's:** the keys Iceberg's view `PropertiesUpdate` sets and
  removes: `ViewMetadata.changes()`, the whole update, as a REST client
  sends it, where the new metadata is exactly the version read with those
  applied. Otherwise (a catalog transaction's view changed by several
  updates), the keys whose values differ between the version read and the
  new metadata. An update that changes no key goes whole, and applies only
  at the version read.
- **A table's:** the delta's keys whose values differ between the version
  read and the new metadata, and the keys the commit's own changes set or
  remove (`TableMetadata.changes()` after the version read's, which a REST
  client sends), at their values in the new metadata: a transaction that
  sets a key and then removes it, or sets it back, carries it (a commit
  that changes nothing else goes whole, applying only at the version read,
  as `SPEC_TM.md` says of statistics). Iceberg's
  `replaceProperties` records no others. So a key that one update of
  several keys sets to the value it had at the read, or removes where it
  was absent, is in no record: by key, a merge leaves another writer's
  change of that key since, where Iceberg's client retry would apply the
  update's value again, and a REST server would not. An update of one key
  that changes nothing commits nothing, in Iceberg and here.

### Namespaces

`SetNamespaceProperty` and `RemoveNamespaceProperty` say their form in a
oneof, its member written even when 0:

```protobuf
oneof condition {
  int32      properties_version = 2;  // versioned: must match; -1 if the
                                      //   namespace is late-bound
  MergeByKey merge              = 5;  // by key (an empty message)
}
```

The checkpoint's `Namespace.properties_version = 6` (absent while 0) counts
the changes of the namespace's properties: each property set or removed, in
either form, adds one, and nothing else moves it. Only a versioned property
change reads it; a namespace's drop and a binding by version read the
version of its children, so a property change and a change of the children
never conflict.

- **Versioned:** applies where the namespace's `properties_version` is the
  one read, else `namespace: properties`, or `namespace: gone`. A namespace
  the same record creates (a late-bound id, with -1) has nothing to check;
  a concrete namespace with -1, a late-bound one with a version, or a
  version past the namespace's fails the read.
- **By key:** applies wherever its namespace exists (by id), or where the
  same record created it (a late-bound id). The one rejection is
  `namespace: gone`.

A record with neither member reads as `properties_version` 0, as a create
whose condition names neither member reads as version 0. Both forms'
rejections are stable (S2): `properties_version` only grows, and namespace
ids are never reused.

### Views

`UpdateView`'s `metadata` oneof holds, besides the whole metadata
(`inline_metadata`, `metadata_location`), a change of an inline view's
properties alone in either form, a `SetViewProperties`
(`map<string,string> updated = 1; repeated string removed = 2`, as
`SetTableProperties`): `versioned_properties = 7` or `merged_properties =
6`. Whole metadata applies only at the version read (VIEWS.md V6).

- **Versioned:** applies only where the view is at the version read (`view:
  version`, `view: gone`) and inline there (`view: in a metadata file`),
  the condition a whole update has.
- **By key:** applies on the version read or any later one, where the view:
  - exists (by id), else `view: gone`;
  - is inline, else `view: in a metadata file`: replay holds no metadata of
    a pointer view to change;
  - has had its name and the form of its metadata since the version read,
    else `view: renamed or moved`. Iceberg's retry looks the view up by its
    old name, and a view moved to a file and back is judged as one that
    left. `View.identity_version = 8` (absent while 0) is the view's
    version when it last took its name or its form (a rename; a whole
    update or create that moves it between a metadata file and inline); a
    view inline since its create has 0.

In either form, a version read past the view's, or below 1, fails the read,
as does a change that names no key or sets a key it removes. The rejections
are stable (S2): ids are never reused, a view's version and
`identity_version` only grow, and a view in a file comes back inline only by
an update that moves it past the version read.

Apply moves the view to one past its version where the record lands. Its
metadata is the view's there with the keys set and removed through
Iceberg's builder (`ViewMetadata.buildFrom(...).setProperties(updated)
.removeProperties(removed).build()`, which also expires versions past
`version.history.num-entries`, as Iceberg's update does), encoded as its
writer would (V4). A record whose `version.history.num-entries` is not a
positive integer fails the read: no writer sends one, since the builder
refuses it.

Replay defers that work. A view's entry holds its encoded metadata and the
property changes since, in log order, and makes the metadata when something
reads it (a load, a checkpoint, a drop that keeps the view), or once 64
changes have gathered. A decode, apply and encode of a w3 view takes about
44 µs and allocates about 50 KB on the dev box, and every client folds every
record: 128 clients folding w3's 167 view updates a second at 10 times its
rate would spend about a core and 1 GB/s of garbage on it. The deferred
form makes the same bytes: each change is built, in order, on the metadata
the one before built, and a JSON round trip changes nothing the builder
reads. Under `fileio.catalog.replay.check` each making is checked against a
decode, apply and encode of each change in turn.

The metadata replay makes is the one the writer committed, its properties
perhaps in another order: a writer sends the keys only where the view as it
read it, with them applied, is its new metadata, and the whole metadata
otherwise. An inline view's metadata is held to
`fileio.catalog.inline.max.update.size` only where a writer sends it whole: a
change of its properties alone, in either form, leaves the view inline
whatever its size, where a whole update past the bound moves it to a
metadata file.

A pointer writer (`fileio.catalog.inline` false), and any writer of a view
in a metadata file, writes a metadata file and sends its location, which
applies only at the version read: replay cannot change a file.

### Tables

An inline table's delta carries the keys it sets and removes in a
`SetTableProperties`, as `TableMetadataUpdate.set_properties = 10`
(versioned, and in every delta that changes more than properties) or
`merged_properties = 21` (by key, only in a delta of properties alone:
`TableChange.onlyProperties`; in any other delta it fails the read). A
delta of properties alone reads, where it lands:

| Encoding | Versioned (`set_properties`) | By key (`merged_properties`) |
|---|---|---|
| `concern-vector`, `blind-append`, `partition-vector`, `manifest-window` | the properties, and the schema if it sets a column's metrics mode | the table itself, and the schema if it sets a column's metrics mode (`ConcernVectorEncoding.propertiesAlone`) |
| `lamport-minus-properties` | the version | its one stamp: anything other than properties |
| `lamport` | the version | the version |

A delta that changes properties and more (a table transaction's append and
property set) reads the properties too, whatever its writer's setting.

- **The table itself** (`TABLE`): a rename, a move between pointer and
  inline storage, a location or format change, and anything an encoding
  cannot see into stamp it. A rename, because Iceberg's retry looks the
  table up by its old name.
- **The schema,** for a key `write.metadata.metrics.column.<name>`:
  Iceberg's `PropertiesUpdate` checks those keys against the schema it
  applies to (`MetricsConfig.validate`), and a schema change since may have
  dropped or renamed the column, where Iceberg's retry of the update fails:
  a record that read only the properties would be admitted where the retry
  commits nothing (I12). The conflict matrix holds both forms to the retry
  (`TestConflictMatrix.metricsModeOutcomes`).
- **`lamport`** stays the strict arm: the version.
- **A pointer table's** update and full metadata keep the Lamport witness:
  their record carries the whole table.

### Catalog transactions

- A namespace's property changes stay writes that read nothing, bound at the
  commit (CATALOG_TRANSACTIONS.md "One read"): versioned, on the properties
  version of the read the commit stages on, and staged again on the read a
  rejection on them alone was judged on; by key, on the namespace's
  existence alone, so a rejection means it is gone, and the restaging that
  follows finds it gone.
- A view's change of its properties alone goes as one, read at the version
  the transaction read. Versioned, the commit's read must still hold the
  view at that version, or the transaction fails as it stages, as for a
  view's replace; by key, it lands on a later version too.
- A table's goes as a delta judged by the encoding, as a table commit's
  does.

### Invariants

- **S2:** stated for each entity above.
- **I2:** a copy of a versioned record that applied once fails its own
  verify (the version it read has moved). A copy of a record by key is not
  rejected by its own verify (the second line of defence): a property set
  is idempotent alone, but not in order (A, then B, then a copy of A would
  undo B). The committed set alone keeps it once (I2's first line), as for
  every record. A blind append's copy, by contrast, still fails on its
  snapshot ids.
- **I11:** replay's encode of a view is deterministic, and the deferred form
  makes the bytes a step-by-step apply makes (checked under the replay
  check).
- **I12:** a versioned record is admitted only where its writer's read
  holds; one by key as above, but for the table keys a multi-key update
  leaves unchanged.

### Wire bytes

Measured with `ProtoCodec` on w3's shapes: a namespace of Polaris' tree
(`ns0.ns1.ns3.ns7`); a view there (10 columns, 10 properties, one version,
`SELECT * FROM t0`, its location on ADLS); an inline table (10 columns, 10
properties, no snapshots); key `bench.key3` set to a 20-character value,
ids and versions below 128 (one byte each). The intention, without the log
record's envelope:

| Record | Versioned | By key |
|---|---:|---:|
| namespace property set | 42 B (43 B past properties version 127) | 42 B |
| view property set | 46 B | 46 B |
| table property set (an inline delta) | 59 B | 60 B |

A versioned namespace change carries its `properties_version` (2-3 B); a
namespace change by key its empty `merge` (2 B). The view's two forms differ
only in the oneof's field number; the table's by key takes a field number
past 15, whose tag is two bytes. A whole update of the same view, which
carries its metadata (`UpdateView.inline_metadata`), is 576 B (611 B on
catalog-bench's w3 view), about 20 B more for each key the view gains.
Checkpoint rows: `Namespace.properties_version` (2-3 B) is on a namespace
only once a property of it changed; `View.identity_version` (2-3 B) on a
view only once it was renamed, or moved between a file and inline.

## Commits

A writer stages a transaction on a read (`CatalogMutation`, on the `Replica`
`CatalogLog.read` returns), and `CatalogMutation.intention()` turns its
pending changes into actions ([Late-Binding](#late-binding)).
`CatalogLog.commit` commits the intention with the log's commit loop
([LOG.md](LOG.md) §"The commit loop") and maps its outcomes onto Iceberg's:

| The log's outcome | The catalog throws |
|---|---|
| returned | nothing: the transaction took effect, once |
| rejected, `CONFLICT` | `CatalogMutation.explain` of the state it lost to: `AlreadyExistsException` if a pending create or rename destination now collides, `NoSuchTableException` if a rename's source is gone (checked first, as `renameTable` does), else `CommitFailedException` |
| rejected, `BEYOND_FLOOR` or `BEYOND_HORIZON` (no copy of the record can apply) | none at first: the record is sent again under an id minted past the floor of the read that found it passed, up to the commit loop's attempts; then `CommitFailedException` |
| rejected, `TOO_LARGE` (on a log that cannot replace itself) | `RecordTooLargeException`, a `CleanableFailure` Iceberg does not retry: the same record is as large again ("Size Budget" in [SPEC_TM.md](SPEC_TM.md)) |
| rejected, `REFUSED` (the store refused the write with a client error) | `CommitRefusedException`, a `CleanableFailure` Iceberg does not retry: the store refuses the same write again |
| rejected, any other reason | `CommitFailedException` |
| unknown | `CommitStateUnknownException` |

Iceberg deletes a commit's new files on a `CleanableFailure` such as
`CommitFailedException` (and, for table operations that do not require strict
cleanup, on any failure but `CommitStateUnknownException`), so reporting a
landed commit any other way loses the files its snapshot references (I10).
The catalog restages namespace operations, renames, drops and table creates
on a fresh read and retries their `CommitFailedException`, up to Iceberg's
default number of attempts, five (`LogCatalog.commitOnAFreshRead`,
`dropTable`, `FileIOTableOperations.commitCreate`), waiting before each
retry as the commit loop waits after a lost race
(`fileio.catalog.race.retry.basis`, `.min-wait-ms`). Once its attempts run
out, an operation throws `ServiceUnavailableException`, a `CleanableFailure`
that says nothing took effect and the operation may be run again; a create
reads the catalog once more first, and if its table exists by then throws
the conflict, which Iceberg's builder reports as `AlreadyExistsException`, so
no create reports a table that does not exist as existing
(`TestCatalogRegressions$CreatesThatKeepLosingToSiblings`). `commitTransaction`
does not retry; a catalog transaction's commit, staged on its catalog's newest
read, is staged again once, on a newer read, where that read may be what
fails it: a refused change, a table whose metadata file there is gone, or a
record rejected only on its writes that read nothing
([CATALOG_TRANSACTIONS.md](CATALOG_TRANSACTIONS.md) "One read"). A catalog
transaction sends its update of an inline table that adds snapshots and moves
branches to them as a delta from the version it first read, which the
encoding judges where the record lands and the commit loop carries over lost
races, so its rejection is a real conflict; it pins any other update of a
table it writes, at the version it first read ([errata.md](errata.md) D12
(other txn updates pin version)).

Under serializable isolation the record also says what the transaction read
of each table, as its commit checked it on the state it builds on: a
`ReadTable` at that version whose refs are the branches and tags it scanned
(a read witness; a load is not a read, CATALOG_TRANSACTIONS.md). The encoding
judges it by what changed of those refs, and of the schema, since, as it
judges a table update ([Conflict Encodings](#conflict-encodings)), so
another writer's change landing first that leaves them alone (a property, an
expiry, another branch) need not fail it, and a rejection stays one (S2). A
branch it read that had no snapshot, and a declared read of the whole table
(`CatalogTransaction.declareRead`), hold the table's version: a `ReadTable`
without refs (a read pin). `fileio.catalog.txn.read.witness` `false` sends
every read as a pin (for ablation).

A commit that deletes old metadata files
(`write.metadata.delete-after-commit.enabled`) deletes, once it has landed,
the real files the metadata log of the version it read names and that of
the table as its commit landed does not: a delta merged onto a changed
table lands with the log replay keeps, under the bound
(`write.metadata.previous-versions-max`) the table has there, which may keep
files the writer's own metadata drops
(`TestCatalogRegressions$MetadataFilesDeletedAfterAMergedCommit`). A writer
that cannot load the table it landed deletes none.

A load reads the catalog, then a pointer table's metadata file, and a drop
with purge or a commit that deletes old metadata files
(`write.metadata.delete-after-commit.enabled`) may land between the two and
delete the file. A load or refresh whose pointer's file is missing reads the
catalog again (`FileIOTableOperations.readPastMissing`;
`TestCatalogRegressions$LoadRacingAPurge`): a table dropped is
`NoSuchTableException`, a pointer moved on loads the file it names, and only
a file the catalog still names is `NotFoundException`, a lost file. An
operation that loads a table from the read it stages on (a drop with purge,
`reinline`, `commitTransaction`) takes the file gone as a change since its
read (`LogCatalog.tableOpsAsRead`;
`TestCatalogRegressions$StagedReadRacingAPurge`): `NoSuchTableException` if
the table was dropped, else `CommitFailedException`, which the drop and the
reinline retry on a fresh read. Iceberg's own refresh reports the race as the
missing file too: C29 (load racing a purge) in
[ICEBERG_ISSUES.md](ICEBERG_ISSUES.md), fixed on the fork's `core-fixes`; the
catalog does not depend on that fix. A drop with purge whose table's metadata
file is lost (a fresh read still names it) drops the table and leaves its
files, as Iceberg's metastores do (apache/iceberg#5510;
`TestCatalogRegressions$PurgeOfATableWithALostMetadataFile`).

A drop that keeps the table's files (`purge` false: Spark's `DROP TABLE`
without `PURGE`, REST's drop) leaves a table any Iceberg catalog can bring
back: a pointer table's metadata file is in storage, and `registerTable`
with it restores the table. An inline table's metadata is in the log alone,
so such a drop first writes the version it drops to the table's metadata
directory as a pointer table's is: a manifest list file for each snapshot
whose list the catalog holds inline (read from its pages where sealed), then
a metadata file naming them (`fileio.catalog.drop.materialize`, default
true). The drop record follows; one that loses its race deletes what it
wrote and writes the table again from its next read. A write that fails
(the table's storage refusing it) fails the drop, which deletes the files
it wrote before the failure (best effort, logged). A catalog transaction's
drop does the same, once its record is staged; a failure to write one of
its tables deletes what it wrote for every table. With
`fileio.catalog.drop.force` (default false) such a drop goes on and logs a
warning: the table's files stay with no metadata file to register, for a
GC by listing, as a purge whose writer fails after its drop landed leaves
them (design.md I10). The newest metadata file in the directory is the
one to register.

The catalog's log properties (`LogCatalogProperties`) configure the commit
loop: `fileio.catalog.max.append.count` and `max.append.size` set when it
compacts ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md) §"Commits on one object"),
`fileio.catalog.committed.retention.ms` how long the committed set keeps an id
([LOG.md](LOG.md) §"The committed set and GC"),
`fileio.catalog.throttle.retry.min-wait-ms` the backoff after a throttled
write, and `fileio.catalog.race.retry.basis` (with `race.retry.min-wait-ms`)
the backoff after a lost race. None of them is in a record: each writer's own
settings decide how it commits, and writers with different settings share a
catalog. [CONFIGURATION.md](CONFIGURATION.md) lists every property with its
default.

## Late-Binding

Writers never allocate entity IDs. A create action carries a negative
late-bound ID, and replay binds it to a real ID:

- `CatalogMutation.intention()` sorts new namespaces by depth (parents
  before children) and numbers new namespaces, tables and views `-1, -2,
  ...` (separate sequences). Actions later in the same transaction reference
  a new entity by its late-bound ID.
- A create carries no version of its own: replay gives the new entity
  version 1. A field that names another entity's version or removals
  (`parent_version`, `namespace_version`, `new_namespace_version`,
  `properties_version`, and the `*_removals` beside them) is `-1` when that
  entity is created in the same txn; a property change by key names such a
  namespace by its late-bound ID alone.
- On replay, `CatalogIntention.apply` binds each late-bound ID, at its
  defining create, to the replaying state's next namespace, table or view ID
  (`ProtoCodec.IdBinding`), and resolves later references to it. Every
  reader replays the log in the same order, so every reader assigns the
  same IDs.
- A record that references a late-bound ID before (or without) the create
  that defines it, that defines one twice, or whose create names a concrete
  ID, which could bring back an ID a drop retired, fails the read: no writer
  sends one.

Binding at replay is what keeps concurrent creates apart. Were writers to
allocate IDs from their own read, two writers that read the same state and
created unrelated entities (tables in different namespaces, say) would write
records with the same ID; both records would verify, and replay would let the
second overwrite the first.

## State Model

The catalog state is held in `CatalogState` (immutable). A read of the log
(`Replica`, [LOG.md](LOG.md) §"Replay") pairs it with the log's identity
(`logId`, a UUIDv7), its committed set (`committed`, a `CommittedSet`), the
tail the read ended at, and the number of intention records after the
checkpoint (`intentionRecords`). A builder that continues a state shares its
maps (`SharedMap`) and copies only the buckets a record changes:

| Field                | Type                             | Description                          |
|----------------------|----------------------------------|--------------------------------------|
| `nextNamespaceId`    | `int`                            | Next namespace ID replay binds       |
| `nextTableId`        | `int`                            | Next table ID replay binds           |
| `nextViewId`         | `int`                            | Next view ID replay binds            |
| `namespaceById`      | `Map<Integer, NsEntry>`          | Namespace ID → entry                 |
| `namespaceLookup`    | `Map<Namespace, Integer>`        | Namespace path → ID (derived)        |
| `nsProperties`       | `Map<Integer, Map<Str, Str>>`    | Namespace ID → properties            |
| `tableById`          | `Map<Integer, TblEntry>`         | Table ID → entry                     |
| `tableLookup`        | `Map<TableIdentifier, Integer>`  | Table name → ID (derived)            |
| `viewById`           | `Map<Integer, ViewEntry>`        | View ID → entry                      |
| `viewLookup`         | `Map<TableIdentifier, Integer>`  | View name → ID (derived)             |
| `tblInlineMetadata`  | `Map<Integer, InlineTable>`      | Table ID → its metadata: encoded bytes with their codec, and/or the fields replay keeps |
| `tblManifestPrefix`  | `Map<Integer, String>`           | Table ID → manifest prefix           |
| `manifestPool`       | `Map<Integer, Map<String, ManifestFile>>` | Per-table manifest pool     |
| `snapshotManifests`  | `Map<Integer, Map<Long, List<String>>>`   | Per-snapshot manifest paths |
| `poolOrdinals`, `nextOrdinal` | `Map<Integer, Map<String, Integer>>`, `Map<Integer, Integer>` | Per-table pooled manifests' ordinals, and the next |
| `sealedBlocks`       | `Map<Integer, SortedMap<Long, SealedBlock>>` | Per-table sealed snapshot blocks |
| `conflictEncoding`   | `ConflictEncodings.Config`       | The conflict encoding, its buckets and hash; null: unset (`lamport`) |
| `snapshotBlock`, `snapshotWindow` | `int`, `int`        | Snapshot paging; block 0 pages nothing |
| `conflictStates`     | `Map<Integer, EncodingState>`    | Table ID → the encoding's state of it |

Inline-only fields (`tblInlineMetadata`, `tblManifestPrefix`, `manifestPool`,
`snapshotManifests`, `poolOrdinals`, `nextOrdinal`, `sealedBlocks`) are
described in [SPEC_TM.md](SPEC_TM.md) and [SPEC_ML.md](SPEC_ML.md); an
`InlineTable` is design.md §"Replay State"'s. A state also keeps what no
checkpoint encodes: the pages its records dropped that no compactor has
deleted yet, and how many of each table's pooled data manifests have no first
row id. The committed set is queried in place (`CommittedSet.contains`);
`ids()` decodes a `Set<UUID>` on demand, for tests and tooling.

**The root namespace** is an ordinary `NsEntry` row with id 0
(`parentId = 0`, `name = ""`), present in every catalog and written to
the checkpoint with the other namespaces. `parentId = 0` means "child of
the root". Because it is a row, the root is versioned like any other
parent: creating or dropping a top-level namespace bumps its version, and
dropping one its removals, so top-level creates bind their names as
sibling creates do under any other parent. The root is otherwise
reserved:

- it is not addressable by name: `namespaceLookup` omits it, so
  `Namespace.empty()` does not exist as far as callers are concerned;
- no action may create or drop it: a `CreateNamespace` or `DropNamespace`
  with id 0 fails the read;
- tables and namespace properties cannot live on it. Writers enforce
  this, not replay: `CatalogMutation` treats the empty namespace as one
  that does not exist, and `LogCatalog.isValidIdentifier` rejects a
  table identifier with an empty namespace.

**Entry classes:**

- `NsEntry(int parentId, String name, int version, int removals, int
  propertiesVersion)` — namespace metadata; `version` is its children's,
  `removals` counts the names it has freed, `propertiesVersion` its
  properties' changes. The `namespaceLookup` map is rebuilt from
  `namespaceById`, by walking parent chains, by a build that adds a
  namespace.
- `TblEntry(int namespaceId, String name, int version, String metadataLocation)`
  — table metadata. For inline tables `metadataLocation` is null; the
  metadata lives in `tblInlineMetadata`.
- `ViewEntry(int namespaceId, String name, int version, ...)` — a view: its
  metadata file's location, or its metadata inline with its codec, exactly one
  of the two, and its `identityVersion`. An inline view's metadata is the
  bytes some version had and the changes of its properties alone since,
  applied when read ([Property Changes](#property-changes)). No namespace
  holds a table and a view of one name (design.md I13).

A table ID appears in either `tableById` with a non-null `metadataLocation`
(pointer mode) or in `tblInlineMetadata` (inline mode), never both. Inline
tables also appear in `tableById` with `metadataLocation = null` so
`tableLookup` resolves them uniformly. Applying `UpdateTableLocation`
clears the table's inline state (metadata, manifest pool, snapshot refs);
applying a full `UpdateTableInline` clears the location. A checkpoint
encodes an inline table without a location, so a table holding both
would lose its metadata file there.

## Action Verification Rules

Replay applies a record only if the committed set admits its id (not in the
set, and above its GC horizon and its floor; [LOG.md](LOG.md)
§"The committed set and GC") and `CatalogIntention.verify` accepts it. A record it cannot
replay (its id is not a UUIDv7; its intention, or a `TableMetadataDelta` it
carries, does not decode; a value this build does not know, such as a
conflict encoding or an inline metadata codec; a value no writer sends) is
not rejected: replay fails the read, naming it, unless the reader skips it by
its id (`fileio.catalog.replay.skip`; [LOG.md](LOG.md) §"Replay"). Among the
values no writer sends, checked against the record alone:

- a late-bound id referenced before (or without) its defining create,
  or defined twice, or a create that names a concrete id
  (`ProtoCodec.IdBinding`; [Late-Binding](#late-binding));
- an action on a namespace, table or view that another of its actions
  drops (`CatalogIntention.selfConsistent`): every action verifies
  against the state before the transaction, so such a record would pass
  and apply to a state no read could build;
- two actions that bind one name: creates of it, or renames onto it, of
  tables and views in one namespace, whose names are one set, or of
  namespaces under one parent (`CatalogIntention.nameBoundTwice`). Each
  verifies against the state before the transaction, where the name is
  as its writer read it, so the record would bind the name twice, which
  no checkpoint holds. A writer binds a name once in a record, one it
  frees too, after the drop or rename out that frees it.

And checked against the state where the record lands: a version a record
read of a namespace, table or view, or a namespace's removals it read for a
create by name, past the entry's there (`ProtoCodec.checkNotAhead`). Both
only rise, and a writer reads them from a state the log held before its
record; a rejected record is not committed, so a later copy of one ahead
could otherwise apply once the entry caught up. And, as each action applies,
after the record's actions before it, a name it binds that is taken there
(`CatalogIntention.apply`): a create or rename bound by its namespace's
version reads that version alone, which every create, drop and rename in the
namespace moves, so where it holds the name is as the writer read it; a
writer that read the name taken sends no such action, and one that read it
freed by the record's own drop or rename out sends that action first.

`CatalogIntention.verify` rejects a record whose:

- action fails its own `verify()`, checked against the state before the
  transaction, not after the record's earlier actions (every `verify()` is
  stable, S2: one that fails where its record lands fails on every later
  state, which `spec/TestVerifyStabilityProperties` checks, N1):

| Action                   | Precondition                                              |
|--------------------------|-----------------------------------------------------------|
| CreateNamespace          | the name binds in the parent (below)                      |
| DropNamespace            | namespace version (its children's) matches; a drop of the root (id 0) fails the read |
| SetNamespaceProperty     | versioned: the namespace's properties version matches (not its version); by key: the namespace exists; either skipped for a late-bound namespace ([Property Changes](#property-changes)) |
| RemoveNamespaceProperty  | as SetNamespaceProperty                                    |
| CreateTable              | the name binds in the namespace (below)                   |
| DropTable                | table version matches                                     |
| UpdateTableLocation      | the conflict encoding admits it: the table version matches |
| ReadTable                | the conflict encoding admits it: a read pin's table version matches; a read witness's refs and the table's schema are unchanged since its version |
| CreateTableInline        | the name binds in the namespace (below); its lists give each manifest one entry ([SPEC_ML.md](SPEC_ML.md)) |
| UpdateTableInline        | the conflict encoding admits it ([Conflict Encodings](#conflict-encodings)): under `lamport`, the table version matches; a delta on the version it read that names what the table lacks there (a parent, a parent's list, its manifests' prefix) fails the read, as does an update that numbers a new schema or spec at or below the table's last assigned id or lowers it ([SPEC_TM.md](SPEC_TM.md#schema-and-spec-id-counters)), and a property change by key in a delta that changes more than properties, beside a versioned one, or pinned ([Property Changes](#property-changes)) |
| RenameTable              | table version matches; the new name binds in the destination namespace (below) |
| CreateView               | the name binds in the namespace (below)                   |
| UpdateView               | view version matches (every encoding), and a versioned change of an inline view's properties alone the view is inline there; one by key: the view is inline at that version or later, its `identity_version` at most it ([Property Changes](#property-changes)) |
| DropView                 | view version matches                                      |
| RenameView               | view version matches; the new name binds in the destination namespace (below) |
| SetConflictEncoding      | the catalog has no encoding and has never had a table; another configuration than one of its encoding fails the read ([Conflict Encodings](#conflict-encodings)) |
| SetSnapshotPaging        | the catalog has no paging and has never had a table; a block below 1 or a negative window fails the read |

A version that must match is one its writer read, 0 or more: a negative one
fails the read ([Pointer-Mode Action Messages](#pointer-mode-action-messages)).
So does a view's metadata that is missing, or inline in a codec other than
`CODEC_JSON_GZIP` (VIEWS.md V4), and an `UpdateTableInline` with neither a
delta nor full metadata: a payload in a field the reader does not know would
decode as none.

A name binds in a namespace by the condition the record names
(`ProtoCodec.bindingProblem`):

| Condition (the oneof's member) | Holds where the record lands if |
|---|---|
| `*_version` (`namespace`) | the namespace's version (its children's) is the one read; skipped if the namespace is late-bound (a negative id, with -1); a concrete namespace with -1, or a late-bound one with a version, fails the read |
| `*_removals` (`name`) | the namespace (by id) exists, its removals are those read, and no table or view of it (for a table's or a view's name) or no child namespace of it (for a namespace's) has the name; skipped if the namespace is late-bound (a negative id, with -1); a concrete namespace with -1, or a late-bound one with a count, fails the read |

The name check is the one `CatalogMutation` makes as it stages: a table's
or a view's name against the namespace's tables and views, which share one
set of names (VIEWS.md V7), a namespace's against its parent's children.
Every action verifies on the state before the record, so a create or rename
into a name its own record frees, of a table or a view (a `DropTable` or
`DropView` of what holds it, or a `RenameTable` or `RenameView` of it out),
goes by `*_version`: by `*_removals` the name would be taken
(CATALOG_TRANSACTIONS.md). The record frees a name before it takes it: after
the namespaces it creates and the property changes, its drops of tables and
views come first, then table updates and reads, then renames, each after any
rename out of the name it takes, then creates of tables and views, then
namespace drops (`CatalogMutation.intention`). A
table or a view and a namespace may share a name under either condition.
The `name` condition is stable (S2, [LOG.md](LOG.md) §"Unconditional
appends"): namespace ids are never reused, removals only grow, and a taken
name is freed only by an action that adds to them, so a record it rejects
it rejects on every later state, though the name be freed again. "Name
absent" alone would not be: a create rejected because its name was taken
would apply once the table was dropped, from a late copy of its record.

Each `apply()` bumps the version of any entity whose state it mutates: a
table update or rename bumps the table (an update from its version where
the record lands), and a create starts its entity at version 1. A
namespace's version covers its children: creating,
dropping or renaming a child bumps the parent namespace (a rename bumps
both, when they differ). Its properties have a version of their own
(`properties_version`), which setting or removing a property bumps, in
either form, and which only a versioned property change reads (one by key
reads only that the namespace exists): a property change and a change of
the children never conflict, as a table's concerns are stamped apart
([Property Changes](#property-changes)). A namespace's removals count the
names freed in it: `DropTable` and `DropView` add one to their namespace's,
`DropNamespace` to its parent's, and `RenameTable` and `RenameView` to the
namespace they leave, even when the new name is in the same namespace. A
view's create, drop and rename bump namespaces' versions as a table's do, so
a namespace's drop staged before a view's create fails (VIEWS.md V8); an
`UpdateView` bumps only the view. A create by name bumps its namespace's
version as one by version does, so a namespace's drop, and a create by
version, conflict with it. `ReadTable` changes nothing.
See [design.md](design.md) for the operation × operation conflict matrix
that falls out of these rules.

## Schema Evolution

Protobuf's forward and backward compatibility applies: new field numbers
can be added without breaking old readers. The format has never been
deployed, so a removed field's number is not reserved, and some numbers are
unused (`Checkpoint` 1 and 8-9, `Intention` 1 and 2, and 2 in
`CreateNamespace`, `CreateTable`, `CreateTableInline` and `CreateView`).

- Unknown fields are silently skipped during decode (`ProtoWire.skipField`
  and `InlineDeltaCodec`'s own, for wire types 0, 1, 2 and 5); an unknown
  wire type throws, failing the read. A newer writer's field that changes
  what a record does would part the readers that skip it from those that
  know it ([errata.md](errata.md) D33 (no scope witness)); with one
  implementation, none arrives.
- An action type the reader does not know fails the read: an engine that
  knows it would apply it, so one that rejected the record, or applied the
  rest of it, would hold another state. So does a table metadata update type
  in a delta (`TableMetadataUpdate`).
- A reader refuses a checkpoint or record that names a conflict encoding it
  does not know (`ConflictEncodings.byName`).
- `Checkpoint.min_reader_version` gates changes a reader cannot skip safely:
  every checkpoint carries the version it needs (2 if it holds a view, else
  1), and a reader refuses one that lacks the field or carries more than it
  supports (`ProtoCodec.SUPPORTED_READER_VERSION`, 2). It gates checkpoints
  only: a record appended to a checkpoint is read by any reader that accepts
  the checkpoint.
- The envelope has its own reader version, `LogCheckpoint.min_reader_version`
  ([LOG.md](LOG.md) §"The envelope"), and the catalog file's header its
  format version ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md) §"Schema
  evolution").

## Key Files

| File | Purpose |
|------|---------|
| `iceberg-fileio-catalog/src/main/proto/catalog.proto` | Protobuf schema (catalog + inline TM + ML) |
| `iceberg-fileio-catalog/src/main/java/.../CatalogStateMachine.java` | The catalog as a state machine: checkpoints and intentions |
| `iceberg-fileio-catalog/src/main/java/.../CatalogState.java` | Immutable catalog state + builder |
| `iceberg-fileio-catalog/src/main/java/.../ProtoCodec.java` | Wire encoding/decoding, `CatalogIntention`, action types |
| `iceberg-fileio-catalog/src/main/java/.../InlineDeltaCodec.java` | Inline TM/ML delta encode/decode/apply |
| `iceberg-fileio-catalog/src/main/java/.../NativeDelta.java` | Replay of a delta on a table's fields |
| `iceberg-fileio-catalog/src/main/java/.../Landing.java` | A delta's late-bound fields where it lands, and what cannot merge |
| `iceberg-fileio-catalog/src/main/java/.../ConflictEncodings.java` | The conflict encodings by name, and a table action's verdict |
| `iceberg-fileio-catalog/src/main/java/.../CatalogMutation.java` | A transaction staged on a read, with its intention |
| `iceberg-fileio-catalog/src/main/java/.../CatalogLog.java` | The catalog's log: reads, commits, Iceberg's exceptions |
| `iceberg-fileio-catalog/src/main/java/.../LogCatalog.java` | Catalog + `FileIOTableOperations`, over any log |
| `iceberg-fileio-catalog/src/main/java/.../FileIOCatalog.java` | `LogCatalog` over an `AtomicFileLog` |
| `intentlog-core/src/main/proto/log.proto` | The envelope ([LOG.md](LOG.md)) |
| `intentlog-fileio/src/main/java/.../AtomicFileLog.java` | The catalog file's layout ([ATOMIC_FILE_LOG.md](ATOMIC_FILE_LOG.md)) |
