# What a client catalog keeps in memory

Status: design and implementation, 2026-12-03. A catalog keeps every inline table in its
encoded form, and a checkpoint leaves each table it encodes as bytes. A budget for the rest of
its tables' decoded forms is next (rule 2).

## What a client holds

A client catalog's replica is the catalog's state: per table its row, and for an inline table its
metadata encoded (`InlineTable`'s bytes), its manifest lists and pool, and its sealed blocks. That
is the **canonical** form: everything else of a table is a pure function of it (design.md "Replay
State", invariant I11). On top of it a catalog makes, and until this change kept for as long as
the table's version was current:
- **fields** (`TableFields`): replay's decoded form, made by a record that touches the table, or by
  a load of a table that was bytes alone;
- **metadata** (`InlineTable.metadata`): a `TableMetadata` made from the fields, by a checkpoint's
  encode of a table replay changed (with every snapshot, eagerly) and by eager loads;
- **loaded** (`InlineTable.loaded`): the `TableMetadata` a load made, with, once a client asks for
  history (an expiry, time travel, `snapshots`), every snapshot, sealed ones included;
- **made snapshots** (`LogCatalog.InlineSnapshots`): the `InlineSnapshot`s and the list copies loads
  made, kept so that the next load reuses them;
- **pages**: the sealed blocks' pages a history read read, decoded.

`RetainedSizes` (test scope) measures them. A writer makes 20 tables of 1,000 merge appends of 8
files each; a reader then loads and plans every table, reads each one's history, lets its handles
go, and drops each structure in turn, the heap measured after collections (MB, all 20 tables;
paging block 64, window 128, unless noted; a later drop counts what earlier ones shared):

| stage | MB | window 1,024 |
|---|---:|---:|
| the reader's first read (its replica) | +5.6 | +34.5 |
| every table loaded, handles kept | +4.3 | +13.9 |
| every table planned | +0.3 | +0.5 |
| every table's history read | +64.9 | +46.4 |
| handles let go | 0.0 | -0.2 |
| made snapshots dropped | -0.2 | -1.2 |
| pages dropped | -14.1 | 0.0 |
| loads' metadata dropped | -45.8 | -15.1 |
| fields dropped | -8.9 | -41.8 |
| left: the replica (bytes, lists, pools, committed set) | 6.2 | 36.9 |

After a history read the derived forms hold 3.5 MB a table against 0.3 MB of canonical form (2.9
against 1.8 at the default window, where nothing is sealed). A client that loads and plans holds
0.2 to 0.7 MB a table more than its replica. Nothing bounded either: a long-lived client (a Spark
session, a Flink job's committer, a maintenance service) kept the derived forms of every table it
ever read until another writer's checkpoint replaced its state, and a client that compacts (each
writer does, `compact.after.commit`) did not even have that, since its state goes on from its own
checkpoint.

A table's handles hold what their loads made whatever the catalog keeps (a `Table` holds its
`TableMetadata`), as with any catalog. The budget is the catalog's own.

## Rule 1: a checkpoint leaves each table it encodes as bytes

A checkpoint's encode of a table replay changed made a `TableMetadata` with every inline snapshot
to encode it and kept it, and kept the fields too. Now `InlineTable.bytes()` keeps only the bytes
(the metadata it encodes is made for the encode alone: a load makes its own, at its location),
and once the runtime has encoded a checkpoint to store, whether or not it lands, the catalog
leaves every inline table that has its bytes as those alone (`StateMachine.checkpointed`,
`InlineTable.leaveEncoded`): the next record or load that touches a table decodes it again,
lazily (`Chain.lazy`). A writer that compacts then holds after its checkpoint what a reader of that
checkpoint holds. The cost is one lazy decode per table that a record or load touches again,
which a reader pays after any checkpoint it reads.

The encodes the runtime's replay check compares are not checkpoints to store, and leave the tables
as they are. Without a checkpoint memo (`fileio.catalog.checkpoint.memoize` false, for ablation)
nothing is left encoded: a checkpoint's encode of a table with lists reads its fields for the
lists' order, which the memo spares the tables unchanged since the last, so each checkpoint would
decode every such table again.

## Correctness

Every form left is made again from the bytes by the code that made it the first time: fields from
bytes (the structural codec; I11's round-trip check at every encode), metadata from fields. An
`InlineTable` always keeps one canonical form: a table is left as its bytes only where it has them.
The caches are volatile and each reader takes one reference and uses it, so a form dropped while a
reader uses it stays whole for that reader.

## Testing

`TestClientMemory`: after a checkpoint (one the runtime stores, on a log of one object and on a
log apart from its checkpoints) a table it encoded is its bytes alone, and reads as before;
without a memo, it keeps its fields; a table without bytes keeps its fields; an encode keeps no
metadata.
