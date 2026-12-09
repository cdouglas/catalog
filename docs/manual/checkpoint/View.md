# View

**A view's row** · `message View` in [catalog.proto][proto] · in `Checkpoint.views` · its whole
metadata, a file's location or inline

A view is an entity of its own kind under a namespace, with its own ids
([VIEWS.md](../../VIEWS.md)). Every version of it is whole: the location of a view metadata file,
or Iceberg's view metadata inline, so a view may change form at any commit. Its namespace's
tables and views share one set of names.

## At a glance

| | |
|---|---|
| In | `Checkpoint.views`, by id |
| Changed by | [CreateView](../records/CreateView.md) (adds it at version 1); [UpdateView](../records/UpdateView.md) (its metadata, whole, or its properties); [RenameView](../records/RenameView.md); [DropView](../records/DropView.md) (removes it) |
| Read by | [UpdateView](../records/UpdateView.md), [RenameView](../records/RenameView.md), [DropView](../records/DropView.md), by its version (a change of its properties alone by its `identity_version`); a binding of a name in its namespace, of either kind, by its name |
| Fails the read | neither `inline_metadata` nor `metadata_location`; inline metadata without its codec, or in another codec than `CODEC_JSON_GZIP`; rows not by ascending id; an id not below `next_view_id`; a namespace the checkpoint lacks; a name a table or a view of its namespace holds already; a negative version; an `identity_version` below 0 or past its version |

### Fields

<!-- generated: fields View -->

|   # | Field               | Type                     | catalog.proto says                                                                                                                         |
| --: | ------------------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------ |
|   1 | `id`                | int32                    |                                                                                                                                            |
|   2 | `version`           | int32                    |                                                                                                                                            |
|   3 | `namespace_id`      | int32                    |                                                                                                                                            |
|   4 | `name`              | string                   |                                                                                                                                            |
|   5 | `inline_metadata`   | bytes, oneof `metadata`  | Iceberg's view metadata JSON (ViewMetadataParser), by codec                                                                                |
|   6 | `metadata_location` | string, oneof `metadata` | a view metadata file                                                                                                                       |
|   7 | `codec`             | InlineMetadataCodec      | With inline_metadata, required (written even when 0): CODEC_JSON_GZIP, the only codec a view takes (the structural codec is a table codec) |
|   8 | `identity_version`  | int32                    |                                                                                                                                            |

<!-- end generated -->

ProtoCodec writes `id`, `version`, `namespace_id` and `name`, then `inline_metadata` with its
`codec` (written even when 0), or `metadata_location`, then `identity_version` unless it is 0. Of
two cases of the oneof, the last a reader meets is the view's (protobuf's rule).

### Example

Inline view `ns.w` of the example catalog ([Checkpoint](Checkpoint.md#example)): one version of
`select id from ns.t`, its JSON gzipped.

<!-- generated: dump catalog View -->

```
offset  bytes                      field                              value
     0  08 01                      View.id = 1                        1
     2  10 01                      View.version = 2                   1
     4  18 01                      View.namespace_id = 3              1
     6  22 01 77                   View.name = 4                      "w"
     9  2a b1 02 1f 8b 08 00 00 …  View.inline_metadata = 5           305 bytes
   317  38 00                      View.codec = 7                     CODEC_JSON_GZIP
```

319 bytes. [Open in the explorer](../../format-explorer/index.html#build=View:0801100118012201772ab1021f8b08000000000000ff7d90dd6ec2300c855f05f93a59698176f4551017267159b4262df90121d4779f430189495b2ea238c7c7feec1b9c0d5d644a46430b55571fb654a26cd44acb357d1e246ebaa5dcea52ad0e0dadb1ae404037788b519ec9073338684b01fda030de03b064dba2282e850bc585b383fa228b01dadd0de275244e09d127155f9acccd975cd750afe7c4fcc3651dda9ccf91004fa7643cb1c06e12cf5ac64598c4eca85e0ea6a1e3e0af7ffb98c1b8234cfb692f4025efc9bd46928ff68f7046faa545632944b4a3b4ac974ddd54d5a65ee6f37bae90ac4566696f93004d1da63eca0c1a4654ccb2036eb1cfa4a3a7c01cf755be6fecd4e775f1cd6fea49c585d18bce0f76e1c2475ea53698bfb33ea2ff7e0cf684ee87e35cee3feab709d9ff03cbfcbef91d0200003800)

<!-- end generated -->

### Code

| | |
|---|---|
| Encode, decode | [`ProtoCodec#encodeView`][ProtoCodec], [`ProtoCodec#decodeView`][ProtoCodec], [`ProtoCodec#checkViewMetadata`][ProtoCodec] |
| Operations | [`LogViewOperations`][LogViewOperations], [`InlineViewMetadata`][InlineViewMetadata] |
| Tests | [`TestLocalViewCatalog`][TestLocalViewCatalog], [`TestViewActions`][TestViewActions] |

## Full description

### Its metadata, whole

A commit to a view carries its whole metadata: inline if the writer inlines
(`fileio.catalog.inline`) and it fits the update size, else in a metadata file whose location the
record names. A view's whole metadata is a few KB gzipped and views are replaced rarely, so a
replace sends it whole, and every version a checkpoint holds reads without the ones before it.
But an inline writer's change of an inline view's properties alone sends only its keys, which
replay applies to the view where it lands ([UpdateView](../records/UpdateView.md#a-property-change-merges-by-key)),
and the checkpoint holds the metadata that makes. The only codec a view takes is
`CODEC_JSON_GZIP`, Iceberg's view JSON gzipped: the structural codec is a table's.

### Its identity version

`identity_version` is the view's version when it last took its name (a
[RenameView](../records/RenameView.md)) or the form of its metadata (an
[UpdateView](../records/UpdateView.md) with whole metadata that moved it between a metadata file
and inline), absent while 0: a view inline since its create, never renamed. A change of its
properties alone read at an earlier version is rejected (`view: renamed or moved`): Iceberg's
retry would look the view up by its old name, and a view moved to a file and back is judged as
one that left. It only grows, so the rejection is stable.

A dropped pointer view's metadata file is deleted once the drop is acknowledged, under
`gc.enabled`. With `gc.enabled` false a dropped view's file is kept, for `registerView`; an inline
view has none, so its drop first writes its metadata to a file (`fileio.catalog.drop.materialize`).

### Names

A view binds its name in its namespace as a table does, and a binding of either kind checks both:
no namespace holds a table and a view of one name ([CreateView](../records/CreateView.md)).

### The reader version

A checkpoint that holds a view needs reader version 2
([Checkpoint](Checkpoint.md#the-reader-version)): a reader from before views would drop them.

[proto]: ../../../iceberg-fileio-catalog/src/main/proto/catalog.proto
[ProtoCodec]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/ProtoCodec.java
[LogViewOperations]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogViewOperations.java
[InlineViewMetadata]: ../../../iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/InlineViewMetadata.java
[TestLocalViewCatalog]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestLocalViewCatalog.java
[TestViewActions]: ../../../iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestViewActions.java
