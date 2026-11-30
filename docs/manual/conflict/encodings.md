# The encodings, one at a time

Each encoding below builds on one above it (`manifest-window` on `concern-vector`, each of the
others on the one just before it) and separates one more thing:

![The six encodings, each drawn around the one it builds on, with what it adds](encodings.svg)

Every verdict and figure on this page is a real replay, generated from the code ([reading the
figures](README.md#reading-the-figures)). A writer stages a record on table `ns.t` at version 4,
another writer's change lands first as version 5, and replay judges the record on version 5.

`ns.t` is an inline table partitioned by `category`: created (version 1), an append to main in
`books` (2), one in `music` (3), and branch `b` created on main's head (4). The records:

| Record            | What its writer commits, through Iceberg                                                                                                                                                                                                                                          | Its footprint                     |
| ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- |
| `append`          | a fast append of a file in `books` to main                                                                                                                                                                                                                                        | `BLIND`                           |
| `overwrite`       | a copy-on-write overwrite of `category = 'books'` under serializable isolation, as Spark sends one: it replaces the partition's files, and its retry checks that no data files or delete files were added there since it read the table, and deletes the partition's files afresh | `VALIDATED`, its scope the filter |
| `range-overwrite` | the same, of `category >= 'm'`: it replaces the `music` file with one in `poetry`                                                                                                                                                                                                 | `VALIDATED`, its scope a range    |

The verdicts, for the changes that tell the encodings apart (`✓`: admitted and merged onto
version 5; otherwise the reason replay gives):

**`append`**

<!-- generated: judge append nothing property append-books append-music append-b rename -->

| Lands first                        | `lamport`        | `lamport-minus-properties`       | `concern-vector`  | `blind-append` | `partition-vector` | `manifest-window` |
| ---------------------------------- | ---------------- | -------------------------------- | ----------------- | -------------- | ------------------ | ----------------- |
| nothing                            | ✓                | ✓                                | ✓                 | ✓              | ✓                  | ✓                 |
| a property set                     | `whole: lamport` | ✓                                | ✓                 | ✓              | ✓                  | ✓                 |
| an append to main in `books`       | `whole: lamport` | `concern: other than properties` | `ref: advanced`   | ✓              | ✓                  | ✓                 |
| an append to main in `music`       | `whole: lamport` | `concern: other than properties` | `ref: advanced`   | ✓              | ✓                  | ✓                 |
| an append to branch `b` in `books` | `whole: lamport` | `concern: other than properties` | ✓                 | ✓              | ✓                  | ✓                 |
| a column renamed                   | `whole: lamport` | `concern: other than properties` | `concern: schema` | ✓              | ✓                  | ✓                 |

<!-- end generated -->

**`overwrite`**

<!-- generated: judge overwrite nothing property append-books append-music append-b -->

| Lands first                        | `lamport`        | `lamport-minus-properties`       | `concern-vector` | `blind-append`  | `partition-vector`            | `manifest-window`                               |
| ---------------------------------- | ---------------- | -------------------------------- | ---------------- | --------------- | ----------------------------- | ----------------------------------------------- |
| nothing                            | ✓                | ✓                                | ✓                | ✓               | ✓                             | ✓                                               |
| a property set                     | `whole: lamport` | ✓                                | ✓                | ✓               | ✓                             | ✓                                               |
| an append to main in `books`       | `whole: lamport` | `concern: other than properties` | `ref: advanced`  | `ref: advanced` | `partition: data files added` | `window: data files added in its checks' scope` |
| an append to main in `music`       | `whole: lamport` | `concern: other than properties` | `ref: advanced`  | `ref: advanced` | ✓                             | ✓                                               |
| an append to branch `b` in `books` | `whole: lamport` | `concern: other than properties` | ✓                | ✓               | `partition: data files added` | ✓                                               |

<!-- end generated -->

**`range-overwrite`**

<!-- generated: judge range-overwrite nothing append-books append-music -->

| Lands first                  | `lamport`        | `lamport-minus-properties`       | `concern-vector` | `blind-append`  | `partition-vector`                  | `manifest-window`                               |
| ---------------------------- | ---------------- | -------------------------------- | ---------------- | --------------- | ----------------------------------- | ----------------------------------------------- |
| nothing                      | ✓                | ✓                                | ✓                | ✓               | ✓                                   | ✓                                               |
| an append to main in `books` | `whole: lamport` | `concern: other than properties` | `ref: advanced`  | `ref: advanced` | `partition: data files added (any)` | ✓                                               |
| an append to main in `music` | `whole: lamport` | `concern: other than properties` | `ref: advanced`  | `ref: advanced` | `partition: data files added (any)` | `window: data files added in its checks' scope` |

<!-- end generated -->

Each column admits at least what the column to its left admits, but for `partition-vector`'s
column on an append to another branch, which the section on it explains. The sections below go
column by column.

## `lamport`

**The pieces:** one, the table. Its version is its stamp, so there is nothing to keep beyond it.

**What a record reads:** the version its writer read. Any change since conflicts, and Iceberg
retries the operation on a fresh read.

<!-- generated: grid append lamport property -->

`append` under `lamport`, after a property set: the record read `ns.t` at version 4 and lands on version 5.

```
                  version
the table         ✗          the witness is the version read (lamport)

○ read   ● changed since 4   ✗ read and changed: a conflict
✗ rejected: whole: lamport
```

<!-- end generated -->

This is the reference the others are measured against: a conflict under `lamport` that another
encoding admits is a retry saved. It is also what every other encoding falls back to where it
cannot see more: a pointer table, full metadata, a read pin, a pinned update, or what Iceberg
commits only once (a schema or spec update, a ref reset or retention change).

## `lamport-minus-properties`

**The pieces:** one concern, everything but a table's properties. A record that touches
properties reads the version, so no witness reads when properties last changed, and the encoding
keeps no stamp of it.

**What a record reads:** a record that touches properties reads the version, as under `lamport`.
Any other record reads "everything else", so it lands after changes to properties alone:

<!-- generated: grid append lamport-minus-properties property -->

`append` under `lamport-minus-properties`, after a property set: the record read `ns.t` at version 4 and lands on version 5.

```
                  other
concerns          ○

○ read   ● changed since 4   ✗ read and changed: a conflict
✓ admitted
```

<!-- end generated -->

Any other change moves "everything else", so the same append fails after an append to another
branch:

<!-- generated: grid append lamport-minus-properties append-b -->

`append` under `lamport-minus-properties`, after an append to branch `b` in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  other
concerns          ✗

○ read   ● changed since 4   ✗ read and changed: a conflict
✗ rejected: concern: other than properties
```

<!-- end generated -->

It is the smallest separation, for measuring what one concern buys.

## `concern-vector`

**The pieces:** six concerns, and a table's refs, hashed by name into 16 buckets. Each bucket
has three stamps, one per kind of change to a ref in it:

| Stamp | Moves when |
|---|---|
| `ADVANCE` | a commit moves a branch to a snapshot it adds |
| `RESET` | a ref moves to a snapshot the table already has (a rollback, a fast-forward, a cherry-pick), or is created on one (a tag, a branch) |
| `DROP` | a commit's snapshot drops manifests from its branch's list (a delete, a rewrite, a merging append) |

**What a record reads** (the full list is in [What each record reads](README.md#what-each-record-reads)):

- a data commit reads the table, the schema, the specs and snapshot removal, and `ADVANCE`,
  `RESET` and `DROP` of each branch it advances. It does not read properties, sort orders or
  other refs;
- a property change reads properties; a sort-order change reads sort orders and the schema;
- an expiry reads the table, the schema, the specs, snapshot removal, and `RESET` of every ref
  bucket: it lands after commits that only add snapshots, and removes what it chose on the table
  it read;
- a read witness reads the schema and `ADVANCE` and `RESET` of each ref it read;
- a statistics change reads the version, as does any record that changes something the
  encoding does not separate, so no witness reads statistics and the encoding keeps no stamp of
  them.

So an append to main lands after an append to another branch:

<!-- generated: grid append concern-vector append-b -->

`append` under `concern-vector`, after an append to branch `b` in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ○··●············
  RESET           ○···············
  DROP            ○···············
                  main 0, b 3

○ read   ● changed since 4   ✗ read and changed: a conflict
✓ admitted
```

<!-- end generated -->

but not after another append to main, which advanced main's bucket:

<!-- generated: grid append concern-vector append-books -->

`append` under `concern-vector`, after an append to main in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ✗···············
  RESET           ○···············
  DROP            ○···············
                  main 0, b 3

○ read   ● changed since 4   ✗ read and changed: a conflict
✗ rejected: ref: advanced
```

<!-- end generated -->

A column rename fails the append too, since a data commit reads the schema.

## `blind-append`

**The pieces:** `concern-vector`'s, and a table's partitions, hashed by spec and values into 64
buckets. Each bucket has one stamp, `DELETES_ADDED`: the version at which a commit, on any
branch, last added delete files there.

**What a record reads:** a blind commit, one whose every new snapshot's producer checks nothing
on retry (an append), reads no version of its branch. It reads only what would make its retry
fail or commit something else, its guards: its branch not reset, no snapshots removed, the specs
and the table unchanged, and, if it merged manifests, its branch's `DROP`. In a v3 table it also
reads `DELETES_ADDED` in the partitions of the files it adds, since a delete file added there
may apply to them. So concurrent appends to one branch all land, each merged onto the one before
(streaming ingest):

<!-- generated: grid append blind-append append-books -->

`append` under `blind-append`, after an append to main in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ·      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ●···············
  RESET           ○···············
  DROP            ················
                  main 0, b 3

                  0         1         2         3         4         5         6
partition bucket  0123456789012345678901234567890123456789012345678901234567890123
  DELETES_ADDED   ································································
                  books 58, music 2, poetry 23

○ read   ● changed since 4   ✗ read and changed: a conflict
✓ admitted
```

<!-- end generated -->

The other append advanced main (bucket 0), which the record does not read, and added data files
in `books`, of which `blind-append` keeps no stamp: none of its witnesses reads one. Its
snapshot takes the other's as its parent where it lands, as Iceberg's retry would commit it. A
blind commit reads no schema either, so it lands after a column rename, as Iceberg's retry
would.

Any other record is judged as under `concern-vector`: the `overwrite` of `books` still fails after
an append to main in `music` (`ref: advanced`, in the second table above).

## `partition-vector`

**The pieces:** `blind-append`'s, and two more stamps in each partition bucket, for the data
files a commit's manifests changed there: `DATA_ADDED` and `DATA_REMOVED`.

**What a record reads:** a validated commit, one whose producers say what their retry would check
(an overwrite, a delete, a row delta, a rewrite, a dynamic overwrite), reads no version of its
branch either. It reads `blind-append`'s guards and the schema, which its retry binds its filters
to, and, for each check, that check's kind of stamp in the buckets its scope names:

| A check's scope      | The buckets it reads                                                                                    |
| -------------------- | ------------------------------------------------------------------------------------------------------- |
| every file           | every bucket                                                                                            |
| a list of partitions | each partition's bucket                                                                                 |
| a row filter         | the buckets of the partitions its projection onto each spec names by equality; every bucket for a range |

So the `overwrite` of `books`, whose checks read data files added, delete files added and data
files removed in `books`'s bucket, lands after an append in `music`:

<!-- generated: grid overwrite partition-vector append-music -->

`overwrite` under `partition-vector`, after an append to main in `music`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ●···············
  RESET           ○···············
  DROP            ················
                  main 0, b 3

                  0         1         2         3         4         5         6
partition bucket  0123456789012345678901234567890123456789012345678901234567890123
  DELETES_ADDED   ··························································○·····
  DATA_ADDED      ··●·······················································○·····
  DATA_REMOVED    ··························································○·····
                  books 58, music 2, poetry 23

○ read   ● changed since 4   ✗ read and changed: a conflict
✓ admitted
```

<!-- end generated -->

and fails after one in `books`, a real conflict, which Iceberg's retry would fail too:

<!-- generated: grid overwrite partition-vector append-books -->

`overwrite` under `partition-vector`, after an append to main in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ●···············
  RESET           ○···············
  DROP            ················
                  main 0, b 3

                  0         1         2         3         4         5         6
partition bucket  0123456789012345678901234567890123456789012345678901234567890123
  DELETES_ADDED   ··························································○·····
  DATA_ADDED      ··························································✗·····
  DATA_REMOVED    ··························································○·····
                  books 58, music 2, poetry 23

○ read   ● changed since 4   ✗ read and changed: a conflict
✗ rejected: partition: data files added
```

<!-- end generated -->

Two limits show in the tables above. A range filter names no partitions, so the
`range-overwrite` reads every bucket and fails after any commit that adds or removes files:

<!-- generated: grid range-overwrite partition-vector append-books -->

`range-overwrite` under `partition-vector`, after an append to main in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ●···············
  RESET           ○···············
  DROP            ················
                  main 0, b 3

                  0         1         2         3         4         5         6
partition bucket  0123456789012345678901234567890123456789012345678901234567890123
  DELETES_ADDED   ○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○
  DATA_ADDED      ○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○✗○○○○○
  DATA_REMOVED    ○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○○
                  books 58, music 2, poetry 23

○ read   ● changed since 4   ✗ read and changed: a conflict
✗ rejected: partition: data files added (any)
```

<!-- end generated -->

And a partition's stamps count every branch's commits, so the `overwrite` of `books` on main
fails after an append to branch `b` in `books`, which `concern-vector` admits, since main did not
move. Iceberg's validation reads only the overwrite's own branch.

## `manifest-window`

**The pieces:** `concern-vector`'s, with no partition stamps. For a data commit it reads the
table's history instead.

**What a record reads:** a blind or validated commit of one snapshot on one branch reads
`blind-append`'s guards (and the schema, if validated) and a window. Replay walks the record's
branch from its head where the record lands back to the record's parent, and judges each check
against every manifest those snapshots wrote, by its content, its counts and its partition
summaries (a row filter through Iceberg's `ManifestEvaluator`), as Iceberg's retry would.

So it admits what `partition-vector` admits, and also a commit by a range filter where no
commit since wrote in its range:

<!-- generated: grid range-overwrite manifest-window append-books -->

`range-overwrite` under `manifest-window`, after an append to main in `books`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ●···············
  RESET           ○···············
  DROP            ················
                  main 0, b 3

window            ○  its checks pass on the manifests written since its parent

○ read   ● changed since 4   ✗ read and changed: a conflict
✓ admitted
```

<!-- end generated -->

and fails one where a commit did:

<!-- generated: grid range-overwrite manifest-window append-music -->

`range-overwrite` under `manifest-window`, after an append to main in `music`: the record read `ns.t` at version 4 and lands on version 5.

```
                  props schema specs sort table removal
concerns          ·     ○      ○     ·    ○     ○

                  0         1
ref bucket        0123456789012345
  ADVANCE         ●···············
  RESET           ○···············
  DROP            ················
                  main 0, b 3

window            ✗  data files added in its checks' scope

○ read   ● changed since 4   ✗ read and changed: a conflict
✗ rejected: window: data files added in its checks' scope
```

<!-- end generated -->

The window walks only the record's branch, so an append to another branch is not in it: the
`overwrite` of `books` on main lands after an append to `b` in `books`. A window replay cannot
read conflicts: a snapshot without an inline list, one sealed in a page, or a window longer than
1,000 snapshots. It is the catalog's default encoding, chosen from the phase 5 contention
campaign.

## What each costs

A stamped encoding keeps its stamps in every checkpoint, for every table it has observed
([conflict_state](stamps.md#layout)). A finer encoding saves retries and costs checkpoint bytes,
and `manifest-window` costs replay a walk of the window for each data commit that lands on a
changed table. design.md's matrix "The same table, per conflict encoding" compares the six on
more pairs of commits.
