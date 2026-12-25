# Iceberg Core Issues

Bugs in Apache Iceberg that this project's fuzzers found, and, from C15
on, a review of Iceberg's commit retry paths that the fuzzers' finds
prompted. None is in `FileIOCatalog`: each one reproduces on Iceberg's
own `InMemoryCatalog`, directly or, for C21 and C22, by applying a
client's updates through `CatalogHandlers` as a REST server does, or,
for C28, C33 and C34, on its `JdbcCatalog` over SQLite. C23
was accepted behavior (A1) until the review, on 2026-10-20, showed which
part of it upstream itself calls a bug.
This page records them for a rebase onto a newer Iceberg. Each issue also
has a document of its own in [iceberg-issues/](iceberg-issues/), for
reports or pull requests upstream. It covers the reproduction, the cause
with links to the 1.12.0 source, the fix, its tests, and what to settle
before a PR.

Upstream fixed C1. The fork fixes C2 to C47 on branch `core-fixes`, each
in an upstream-style commit with its tests, so the project's tests no longer work around any of them.

`TestIcebergCoreIssues` has a canary for each issue up to C36: a test on
`InMemoryCatalog` (on `JdbcCatalog` over SQLite for C28, C33 and C34) that
asserts the bug is absent, with the message
"Iceberg issue C*n* is back". C37, C39 and C40, in Iceberg's Flink module,
have their canaries in the Flink integration tests (`MaintenanceIT`,
`DynamicSinkIT` for C39, `WritesIT` for C40), with the same message. C38's, C41's, C42's,
C43's, C44's, C45's, C46's and C47's canaries are in `TestIcebergCoreIssues`. Every canary passes against the fork. A
canary that fails means a rebase dropped the fork's fix, or a release
changed the behavior. The canaries assert only that the bug is absent,
not the fork's way of fixing it, so a different fix upstream passes too.
They matter most for C3 and C6, which the fuzzers don't reach reliably.
The file runs in fileio-catalog's build, against the fork. It does not
compile in Iceberg's own test tree: C32's (partitions spec_id read-order
dependent) canary calls `TestMetadataTableOrder`'s helpers, whose class
builds a FileIOCatalog (`LocalCatalogMode`). To check a canary against
stock Iceberg, copy it into a test class of its own in Iceberg's
`core/src/test/java` (C32's with `TestMetadataTableOrder`'s two static
helpers) and run that class there.

## Status

Checked on 2026-10-16 against Iceberg 1.12.0 and upstream main at
`524fe9e`. On 2026-10-17 the atomicio fork moved from the 1.10.1 release
to the 1.12.0 release. By 2026-10-18 its branch `core-fixes` had all six
fixes, C2 to C7 (see "Rebasing onto a newer Iceberg"). On 2026-10-18 the
per-issue documents were checked against main at `9bbee07`: the files
each fix changes are unchanged there since `524fe9e`, and each fix
cherry-picks onto it (C2's test file only after C7's). C8, found the same
day, was fixed on `core-fixes` on 2026-10-19, as were C9 and C10, found
that day; C9 was checked against main at `6890694bd`, C10 at
`ddbd99073`. C11 to C14 were fixed on 2026-10-20 and checked against
main at `3738f4a97`. C15 to C22, from the review, were fixed the same
day and checked against main at `834441b96`, as were C23, fixed later
that day, and C24, which round 9 of the fuzzers found on 2026-10-21. On
2026-10-21 each issue was checked against a local copy of upstream's
record: every issue and PR (from the GitHub API), every PR's branch, and
the issues@ and dev@ lists, which carry each issue's and PR's discussion.
What that found is in each issue's document. C25, which the review of the
conflict-encoding plan found on 2026-10-24, was fixed that day and
checked against main at `e70a2efcd` and upstream's record. C26 and C27,
which the conflict-encoding fuzz rounds found on 2026-10-25, were fixed
that day; both reproduce on main at `97659351d4`, and both had been
reported upstream, C26 with a fix the stale bot closed, C27 with a fix,
in 2020, that missed the metastores' drop check. C28, which a review of
JDBC's commit path found on 2026-11-03 (for catalog-bench's JDBC
baseline), was fixed that day; upstream had it reported two days before,
with a fix of its main case open. C29, which a search of upstream's
record for fileio-catalog's Bug 86 (load racing a purge) found on
2026-11-12, was fixed that day; it reproduces on main at `e70a2efcd0`,
and upstream has no report of it. C30, which fileio-catalog's encoding
contract found on 2026-11-17 once expiries merged onto changed tables,
was fixed that day; it reproduces on main at `a6bc1f95e3`, and upstream
has no report of it.
C31, which a check of Iceberg's catalogs for fileio-catalog's Bug 117
(merged expiry cleans stale base) found on 2026-11-18, reproduces on
1.12.0 and on main at `a6bc1f95e3`; upstream has no report of it, and the
fork fixed it the same day. C32, which fileio-catalog's differential
fuzzer found in round p12-r0p (2026-11-17), reproduces on 1.12.0 and on
main at `a6bc1f95e3`; upstream has no report of it, and the fork fixed it
on 2026-11-18. C33, which catalog-bench's E7 campaign found on 2026-11-19
(JDBC namespace property updates failing under concurrency), reproduces
on 1.12.0 and on main at `e70a2efcd0`; upstream has no report of it,
though #4220's review noted in 2022 that the method isn't atomic, and the
fork fixed it the same day. C34, the same race in `createNamespace`, found
while recording C33, is reported upstream (#18759) with an approved,
unmerged fix (#18760), which the fork took the same day and narrowed. C35
(a transaction's retry counting its delete files twice in the summary),
which fileio-catalog's rebase oracle found on 2026-11-20 with a table
transaction as R, reproduces on 1.12.0 and on main at `e70a2efcd0`; its fix
is in open PR #17986, which met the same double count by another path, and
the fork took it the same day. C36 (a retried transaction listing an earlier
update's manifest with its first attempt's sequence numbers), which the same
oracle found that day through the catalog's replay check, reproduces on the
fork on v2, where an equality delete another writer committed between the
attempts then applies to rows the transaction added; 1.12.0 has the same
cache without the fork's C2 check. Upstream had it reported on 2026-11-29
(#19186), with a fix in open PR #19187; a check of that PR's cases against
the fork, on 2026-12-17, found the same staleness in `ManifestMergeManager`'s
cache, which reproduces on the fork on v2, and on v3 when the commits that
caused the retry added no rows, and on main on v2 and v3; the fork fixed it
that day. C37 (Flink's orphan-file job warning
of each snapshot without a manifest list), which fileio-catalog's Flink
integration tests found on 2026-12-01, is in Iceberg's Flink module, not
its core; its file is unchanged on main at `e70a2efcd0`, upstream has no
report of it, and the fork fixed it on 2026-12-02. C38 (a metadata-table
task rebuilt from JSON leaving its FileIO open), which the same tests found
on a cluster of processes over an S3 store on 2026-12-02, is in core's task
parsers, unchanged on main at `e70a2efcd0`; upstream has no report of it,
and the fork fixed it the same day: a rebuilt task loads a FileIO for each
read of its rows and closes it when the read ends. C39 (Flink's operators
leaving the catalogs they load open), from the same run, is in the Flink
module's operators; two unmerged PRs closed the dynamic sink's, upstream
closed the Sink V2 aggregator's after 1.12.0 (#18496, which the fork
backports), and the fork closes the rest but the dynamic sink's serializer
cache's, which upstream keeps open by design. C41 (a merging commit taking
a manifest without live files for data, and keeping a delete file no row
needs), which fileio-catalog's rebase oracle found on 2026-12-03,
reproduces on 1.12.0, and the method it changes is unchanged on main at
`a6bc1f95e3`; upstream has no report of it, and the fork fixed it the same
day. C42 (a commit retried after a conflict counting, in its summary's
`manifests-replaced`, the manifests an earlier attempt replaced), which a
probe of snapshot summaries found on 2026-12-07, has been in Iceberg since
1.11.0 (#15003) and is unchanged on main at `a6bc1f95e3`; upstream's open
PR #19187 fixes it as a part, counting by the rule the fork's fix takes,
and the fork fixed it the same day. C43 (a new schema or partition spec
taking the id of one an expiry removed), which fileio-catalog's Bug 189
(reused schema id regenerates) led to on 2026-12-08, has been in Iceberg
since 1.8.0 (specs) and 1.9.0 (schemas), and `TableMetadata.java` is
unchanged on main since 2026-10-07; upstream has a report of one of its
three consequences (#18677, open), whose fixes keep the reuse, and a 2021
maintainer position that schema ids are local to a metadata file, which
predates removal. The fork fixed it the same day by recording the
highest schema and spec ids assigned, a spec change. C44 (a new view
version taking the id of one the view's expiry dropped), which C43's
write-up noted on 2026-12-08, has been in Iceberg since 1.7.2 and 1.8.0
(#12067), and `ViewMetadata.java` is unchanged on main since 2025-10-28;
upstream has no report of it, but a 2023 maintainer position that view
version ids may be assigned any way "as long as there aren't duplicates",
and an open materialized view spec that judges freshness by them. The fork
fixed it the same day by recording the highest version id assigned, a spec
change. C45 (a commit racing a drop with purge reporting a missing manifest
list), which fileio-catalog's fault fuzzer found in soak main2-s-3 on
2026-12-14, is C29's race one read later, in core's commit path:
it reproduces on 1.12.0 through `JdbcCatalog`, the code is the same on main
at `e70a2efcd0`, upstream has no report of it, and the fork fixed it the
same day. C46 (a replace keeping the properties of columns its new schema
lacks), which fileio-catalog's rebase oracle found in soak main6-s-1 on
2026-12-16, has been in Iceberg since 0.11.0 (#2048), and
`TableMetadata.buildReplacement` is the same on main at `e70a2efcd0`;
upstream has no report of it, though a maintainer asked Spark's
`CREATE TABLE ... LIKE` to follow the same rule (#17954, merged
2026-10-14), and the fork fixed it the same day. C47 (a transaction's
expiry deleting files the table it committed into holds), which the
rebase oracle found in soak main15cim-69f6-s-5 on 2026-12-24, is older
than C15 and outlives its fixes: a transaction's expiry cleans up against
the transaction's metadata, which a catalog that applies updates to the
table as it is (REST) has moved past. 1.12.0's C15 masks it, and C15's
open upstream fix (PR #18738) brings it back, as 1.9.2 had it; upstream
has no report of it, and the fork fixed it the next day. The Fork column is
`atomicio`, which sits on `core-perf`, on `core-fixes`.

| Issue | Fork | 1.12.0 | main | Upstream |
|---|---|---|---|---|
| C1. A merging delete renumbers rows | fixed | fixed | fixed | fixed by [#16263](https://github.com/apache/iceberg/pull/16263), in 1.11.0 |
| C2. A retried commit renumbers rows | fixed, `core-fixes` 6c6b6fd | yes | yes | not reported |
| C3. A replace restores an expired snapshot | fixed, `core-fixes` 56527cb | yes | yes | [#13651](https://github.com/apache/iceberg/issues/13651), closed by the stale bot after a maintainer called it a bug; [#16942](https://github.com/apache/iceberg/issues/16942), part of [#16232](https://github.com/apache/iceberg/issues/16232); fix in PR [#16943](https://github.com/apache/iceberg/pull/16943), open |
| C4. A stale handle fails on a newer spec | fixed, `core-fixes` bfc20da | yes | yes | not reported |
| C5. Rewriting manifests fails with no snapshot | fixed, `core-fixes` f723a52 | yes | yes | not reported; fix in PR [#16645](https://github.com/apache/iceberg/pull/16645), open |
| C6. A repeated cherry-pick leaves the table unplannable | fixed, `core-fixes` 724608a | yes | yes | not reported |
| C7. The all_* tables miss row ids | fixed, `core-fixes` 2779515 | yes | yes | not reported |
| C8. A DV older than its data file leaves the table unplannable | fixed, `core-fixes` 1d46241 | yes | yes | not reported; maintainers oppose fixing it in planning (see C8) |
| C9. A create-or-replace replaces a table created since it began | fixed, `core-fixes` b7a2abd | yes | yes | not reported; PR [#16943](https://github.com/apache/iceberg/pull/16943) would change it (see C9) |
| C10. An expiry that retries fails on what its first attempt removed | fixed, `core-fixes` 8900018 | yes | yes | not reported |
| C11. An append commits files of a spec another writer removed | fixed, `core-fixes` 69e83ef, a98495281a | yes | yes | not reported |
| C12. An expiry follows the GC and retention settings of when it was created | fixed, `core-fixes` 0824e0d | yes | yes | `gc.enabled`: PR [#17791](https://github.com/apache/iceberg/pull/17791), open; retention: not reported |
| C13. An expiry that committed reports a failure when its cleanup fails | fixed, `core-fixes` 7f3708a, 078b3c69b4 | yes | yes | not reported |
| C14. A cherry-pick of a snapshot expired since it was picked fails with an NPE | fixed, `core-fixes` b1f2e01 | yes | yes | not reported |
| C15. An expiry in a transaction deletes files before the transaction commits | fixed, `core-fixes` 44fce44 | yes | yes | reported: [#18737](https://github.com/apache/iceberg/issues/18737) (open, 2026-11-01); a regression from [#13631](https://github.com/apache/iceberg/pull/13631), in 1.10.0; fix in PR [#18738](https://github.com/apache/iceberg/pull/18738), open, which keeps C47 |
| C16. A rollback undoes another writer's rollback | fixed, `core-fixes` 14d869e | yes | yes | not reported |
| C17. Location and partition statistics updates fail after one concurrent commit | fixed, `core-fixes` b0669b6 | yes | yes | partition statistics: PR [#18204](https://github.com/apache/iceberg/pull/18204), open; location: not reported |
| C18. Replace, overwrite and merge paths fail with an NPE on a removed spec | fixed, `core-fixes` 4692c71 | yes | yes | not reported |
| C19. A sort order replaced after a rename fails with an NPE | fixed, `core-fixes` 7e4517f | yes | yes | not reported |
| C20. A row delta whose starting snapshot expired fails with IllegalArgumentException | fixed, `core-fixes` b967a0a | yes | yes | not reported |
| C21. Ref and spec removals applied to newer metadata lose a commit or a spec in use | fixed, `core-fixes` 517c1c4 | yes | yes | not reported |
| C22. A snapshot removal applied to newer metadata drops a ref set since | fixed, `core-fixes` a2a7847 | yes | yes | reported in a comment on [#6710](https://github.com/apache/iceberg/issues/6710) and on dev@ (2026-02), not fixed |
| C23. A replace transaction drops what other writers committed since it began | fixed, `core-fixes` 29566e9 | yes | yes | [#16232](https://github.com/apache/iceberg/issues/16232), open; PR [#16943](https://github.com/apache/iceberg/pull/16943), open, which this follows except where it falls back; three earlier attempts closed by the stale bot |
| C24. A commit that removes a data file keeps its deletion vector | fixed, `core-fixes` 7f88e98 | yes | yes | PR [#18197](https://github.com/apache/iceberg/pull/18197), open, whose first commit this takes (its second reverses [#11131](https://github.com/apache/iceberg/pull/11131)) |
| C25. A rewrite with an older data sequence number drops a delete it still needs | fixed, `core-fixes` 0e0e9bb | yes | yes | [#10312](https://github.com/apache/iceberg/issues/10312), closed by the stale bot; PR [#10962](https://github.com/apache/iceberg/pull/10962), open, whose age-off half this takes (maintainers opposed the other half) |
| C26. A row delta whose conflict filter misses a file commits a second DV for it | fixed, `core-fixes` 04a2388 | yes | yes | PR [#15966](https://github.com/apache/iceberg/pull/15966), closed by the stale bot unreviewed; [#17206](https://github.com/apache/iceberg/issues/17206), open, on the unreadable tables it leaves |
| C27. A handle to a dropped table fails with an NPE once it has reported the drop | fixed, `core-fixes` 628063f | yes | yes | [#1513](https://github.com/apache/iceberg/issues/1513), closed by [#1553](https://github.com/apache/iceberg/pull/1553) (0.10.0), which missed the metastores' check of the cleared location |
| C28. A JDBC commit whose UPDATE committed but whose reply was lost is reported as failed | fixed, `core-fixes` d69176a | yes (since 1.6.0) | yes | [#18743](https://github.com/apache/iceberg/issues/18743), open; PR [#18745](https://github.com/apache/iceberg/pull/18745), open, fixes the zero-row UPDATE as the fork does |
| C29. A load racing a drop with purge reports a missing metadata file | fixed, `core-fixes` 207fce3 | yes | yes | not reported (2026-11-12); upstream reports a file the catalog still names as missing on purpose (`CatalogTests.testLoadTableWithMissingMetadataFile`), which the fix keeps |
| C30. A removal of more snapshots than a table has fails with IllegalArgumentException | fixed, `core-fixes` e1853ce | yes | yes | not reported (2026-11-17); Java's client sends one update per snapshot since 1.9.1 (#13100, #13647), which meets it only on a table with no snapshots |
| C31. An expiry cleans up the files of snapshots another writer removed | fixed, `core-fixes` 67a523a | yes | yes | not reported (2026-11-18); [#13568](https://github.com/apache/iceberg/issues/13568), fixed by [#13614](https://github.com/apache/iceberg/pull/13614), the nearest: incremental cleanup's choice, not its base |
| C32. A partitions-table row depends on the order its manifests are read | fixed, `core-fixes` c82e05c | yes | yes | not reported (2026-11-18); #4516's review asked whether such a row would show "a random one" |
| C33. A JDBC namespace property set fails when another writer sets or removes one of its keys | fixed, `core-fixes` d4cc466 | yes | yes | not reported (2026-11-19); [#4220](https://github.com/apache/iceberg/pull/4220)'s review noted it isn't atomic, and rdblue answered that generic SQL has no upsert |
| C34. A JDBC namespace create that loses to a concurrent create fails with UncheckedSQLException | fixed, `core-fixes` 584bcfd | yes | yes | [#18759](https://github.com/apache/iceberg/issues/18759), open; PR [#18760](https://github.com/apache/iceberg/pull/18760), open and approved, which the fork takes and narrows to an INSERT that failed on the key |
| C35. A transaction retried after a conflict counts its delete files twice in the snapshot summary | fixed, `core-fixes` 25bebf2 | yes | yes | not reported as such (2026-11-20); the fix is in PR [#17986](https://github.com/apache/iceberg/pull/17986), open, which met it after a failed manifest write |
| C36. A transaction retried after a conflict lists an earlier update's manifest with its first attempt's sequence numbers | fixed, `core-fixes` 1c38c22 (filter) and e492ea5 (merge) | yes | yes | reported as [#19186](https://github.com/apache/iceberg/issues/19186) (2026-11-29), which also names `SnapshotProducer`'s cache and v3's first row ids (C2's retry case); open PR [#19187](https://github.com/apache/iceberg/pull/19187) fixes all three caches and C42's count, reviewed and not yet approved (2026-12-17) |
| C37. Flink's orphan-file job warns of each snapshot without a manifest list | fixed, `core-fixes` 31a0a67 | yes | yes | not reported (2026-12-02); #15568, #16324 and #17523 change `ListMetadataFiles` for other reasons |
| C38. A metadata-table task rebuilt from JSON leaves the FileIO it loads open | fixed, `core-fixes` 867bb74 and 47c9fb2 | yes | yes | not reported (2026-12-02); reports of other unclosed `S3FileIO`s: #7841, #10144, #10145, #11364, #12539 (fixed by #12540), #15898 |
| C39. Flink's operators leave the catalogs they load open | fixed, `core-fixes` e6411ed | yes | yes | not reported as an issue (2026-12-02); PRs #15275 and #16044 (unmerged) closed the dynamic sink's; #18496 (merged after 1.12.0, backported) the Sink V2 aggregator's; #17437 keeps the serializer cache's open by design |
| C40. Flink's sink loses a writer's last rows when a checkpoint comes between its writers' ends | fixed, `core-fixes` 0372749 | yes (since 1.7.0) | yes | not reported (2026-12-02); [#15846](https://github.com/apache/iceberg/issues/15846) (open) reaches the same replace with unaligned checkpoints, whose fix, PR [#15913](https://github.com/apache/iceberg/pull/15913) (closed by the stale bot), does not reach this case |
| C41. A merging commit takes a manifest without live files for data, and keeps delete files no row needs | fixed, `core-fixes` bc5f8aa | yes | yes | not reported (2026-12-03); [#9383](https://github.com/apache/iceberg/issues/9383) (closed by the stale bot) reports delete files kept by the table-wide minimum, not this |
| C42. A commit retried after a conflict counts the manifests an earlier attempt replaced | fixed, `core-fixes` 72c5271 | yes (since 1.11.0) | yes | not reported as an issue (2026-12-07); open PR [#19187](https://github.com/apache/iceberg/pull/19187) (for [#19186](https://github.com/apache/iceberg/issues/19186), C36's case) fixes it as a part, by the same rule, which its review endorses |
| C43. A new schema or partition spec takes the id of one an expiry removed | fixed, `core-fixes` 69ecc4a (counters `last-schema-id`, `last-spec-id`; spec change) | yes (specs since 1.8.0, schemas since 1.9.0) | yes | not reported (2026-12-08); [#18677](https://github.com/apache/iceberg/issues/18677) (open) reports reuse within one REST commit, and its fixes (PR #18678, stale-closed; PR [#19389](https://github.com/apache/iceberg/pull/19389), open) keep the reuse; #2096 (2021) declined a `last-assigned-schema-id`, ids being "local to a metadata file", before removal existed |
| C44. A new view version takes the id of one the view's expiry dropped | fixed, `core-fixes` 22183ce (counter `last-version-id`; spec change) | yes (since 1.7.2 and 1.8.0) | yes | not reported (2026-12-08); [#12067](https://github.com/apache/iceberg/pull/12067) (1.7.2, 1.8.0) kept the current version by keeping one fewer of the highest; [#8147](https://github.com/apache/iceberg/pull/8147) (2023) left views without REST requirements on the premise that a new version takes a new id; the open materialized view spec ([#11041](https://github.com/apache/iceberg/pull/11041)) and implementation ([#9830](https://github.com/apache/iceberg/pull/9830)) judge freshness by version id |
| C45. A commit racing a drop with purge reports a missing manifest list | fixed, `core-fixes` e2996b2 | yes | yes | not reported (2026-12-14); reports of a manifest list missing for other causes ([#14195](https://github.com/apache/iceberg/issues/14195), [#1398](https://github.com/apache/iceberg/issues/1398), both closed by the stale bot); C29's sibling |
| C46. A replace keeps the properties of columns its new schema lacks | fixed, `core-fixes` 0a2a163 | yes (since 0.11.0) | yes | not reported (2026-12-16); a maintainer asked `CREATE TABLE ... LIKE` to drop the column properties of columns its schema lacks ([#17954](https://github.com/apache/iceberg/pull/17954), merged 2026-10-14) |
| C47. A transaction's expiry deletes files the table it committed into still holds | fixed, `core-fixes` 21ef82d | masked by C15 (1.9.2 has it) | masked by C15 | not reported (2026-12-25); C15's fix in PR [#18738](https://github.com/apache/iceberg/pull/18738), open, has it |

"Not reported" means a search of apache/iceberg's issues, pull requests
and PR branches, and of the issues@ and dev@ lists, found nothing for the
issue (2026-10-21).

## Rebasing onto a newer Iceberg

The fork fixes these issues itself, each in a commit of its own on branch
`core-fixes`, which sits on the release; `core-perf` sits on `core-fixes`,
and `atomicio` on `core-perf`.
Each fix carries an upstream-style test in iceberg-core, and the issue's
workarounds here are gone.

1. Rebase `core-fixes` onto the new release first. Drop each fix that
   upstream merged, and record the release here, and each backport
   ("Backports") the release has. A fix that upstream
   merged comes out empty or conflicts. Before dropping it, check that
   its tests and its canary in `TestIcebergCoreIssues` pass on the new
   release without it.
2. Rebase `core-perf` onto `core-fixes`, then `atomicio` onto `core-perf`.
3. Run the full `iceberg-core` tests on `core-fixes`. Then run
   fileio-catalog's suite on the published fork: its canaries
   (`TestIcebergCoreIssues`) must all pass. Then run the fuzzers long:
   `TestCatalogFaultProperties`, `TestCatalogRaceProperties`,
   `TestInlineDifferentialProperties` and `TestInlineDeltaProperties`,
   which drive Iceberg's APIs, and `spec/TestMultiWriterProperties`, at
   the catalog-format layer. Each sets its tries in
   `@Property(tries = …)`, which no system property overrides (jqwik's
   `jqwik.tries.default` applies only to properties without one), so
   raise them in the source for the run and put them back after. Run one
   with `mvn test -Dtest=TestCatalogFaultProperties`.

## Issues

### C1. A delete that merges manifests gives existing rows new ids

Details: [iceberg-issues/C1.md](iceberg-issues/C1.md).

On a v3 table, a delete whose commit merges manifests gives an existing
data file a new `first_row_id`. In the test, file f6 went from row id 1
to 6. The spec requires the inherited `first_row_id` to be written into
existing and deleted entries when a manifest is rewritten. Without the
merge, f6 keeps its id.

- **Upstream:** fixed by #16263, "Core: Fix row ID assignment for
  EXISTING entry during a manifest merge", released in 1.11.0.
- **Removed on the rebase onto 1.12.0:** the test,
  `aDeleteThatMergesManifestsRenumbersRows`, and the workaround,
  `TestCatalogFaultProperties.V3_PROPERTIES`, which turned off manifest
  merging on v3 tables. The fuzzer merges manifests on v3 tables again,
  and its row-lineage check stays.
- **Canary:** `aDeleteThatMergesManifestsKeepsRowIds`.

### C2. A retried commit gives a manifest a second row-id range

Details: [iceberg-issues/C2.md](iceberg-issues/C2.md).

Suppose a commit had to retry because another commit landed first, and
that other commit gave row ids to a manifest the retrying commit carries,
one written before a v3 upgrade. The retry then gave the manifest a
second range: its data files' row ids changed.

- **Cause:** four caches kept what a commit made on an earlier attempt,
  keyed by `ManifestFile` equality (the path), from the copy of the
  manifest that attempt saw, without `first_row_id`:
  - `SnapshotProducer`'s manifests with metadata (the manifests a commit
    carries: a fast append);
  - `ManifestFilterManager.filterManifest` (kept and rewritten manifests:
    a delete);
  - `ManifestMergeManager.createManifest` (merged bins, keyed by lists of
    manifests: a merge append);
  - `BaseRewriteManifests.requiresRewrite` (a manifest rewrite).
- **Fork:** fixed on `core-fixes` by 6c6b6fd, "Core: Keep the row ids of
  the manifests a retried commit carries". `SnapshotProducer` no longer
  caches manifests that need no metadata, and the other three redo their
  work for a manifest whose `first_row_id` changed. Its tests are the
  `*RetryAfterUpgrade` cases in `TestRowLineageAssignment`, one for each
  cache; each fails without its cache's part of the fix.
- **Removed with the fix:** the test,
  `aRetriedCommitGivesAManifestASecondRowIdRange`, and the workaround,
  `TestCatalogFaultProperties`'s `preUpgrade` map, which exempted the
  files a table had at its v3 upgrade from the check that a row id never
  changes.
- **Canary:** `aRetriedCommitKeepsAManifestsRowIds`.

### C3. A replace transaction brings back a snapshot expired since it began

Details: [iceberg-issues/C3.md](iceberg-issues/C3.md).

A replace transaction commits the table it built at its start, snapshots
included, over whatever changed since
(`BaseTransaction.commitReplaceTransaction`). A snapshot expired in
between therefore came back, though the expiry deleted its manifest
list, so reading that snapshot failed.

- **Upstream:**
  - #13651 reported C3 itself; the stale bot closed it, though
    RussellSpitzer had called it "a bug now". Its fix, PR #13764, was
    closed by the stale bot unreviewed.
  - #16232 (open) reports the general problem: a replace silently
    overwrites concurrent schema, property, data and expiry changes.
  - #16942 (open) reports a concurrent writer's snapshot dropped by a
    `createOrReplace`.
  - PR #16943 (open on 2026-10-21) would fix both for
    `BaseMetastoreCatalog` catalogs, `FileIOCatalog` among them. When the
    table changed, it rebuilds the replacement on the refreshed metadata
    and replays the transaction's updates. It falls back to today's
    behavior when the rebuilt schema, spec, sort order or format version
    would differ, or an update can't be replayed.

  Iceberg means a replace to win over concurrent changes, but it should
  not restore what an expiry removed.
- **Fork:** fixed on `core-fixes` by 56527cb, "Core: Don't bring back
  snapshots expired during a replace transaction". When a retry finds the
  table changed, the replacement drops the snapshots the table had at the
  start but no longer has, and with them any ref that named one. A
  replace still wins over other concurrent changes (A1). The fix is
  smaller than PR #16943, and also applies where that PR falls back to
  today's behavior. Its test is
  `TestReplaceTransaction.testReplaceTransactionWithConcurrentExpiry`.
  C23 supersedes it where the catalog's table builder lets the
  transaction rebuild its replacement; C3's change remains for the
  rest.
- **Removed with the fix:** the test,
  `aReplaceBringsBackASnapshotExpiredSinceItStarted`, and the workaround,
  `TestCatalogFaultProperties`'s check of manifest lists only for the
  snapshots a ref reaches: it checks every snapshot again. Its
  `REPLACE_TABLE` model now drops a ref of the replacement whose snapshot
  was expired since the replace began.
- **Canary:** `aReplaceDoesNotBringBackASnapshotExpiredSinceItStarted`.

### C4. A stale handle fails on a manifest in a newer partition spec

Details: [iceberg-issues/C4.md](iceberg-issues/C4.md).

A handle loaded before another writer added a partition spec couldn't run
some commits once the table had a manifest in the new spec. These failed
with a `NullPointerException`:
- a delete by path;
- an overwrite by row filter;
- a dynamic partition replace;
- a row delta that removes a delete file;
- a manifest rewrite.

- **Cause:** `MergingSnapshotProducer`'s filter managers and
  `BaseRewriteManifests` took the partition specs of the handle's metadata
  when they were created. Their commit then refreshed to metadata with a
  spec they didn't have.
- **Fork:** fixed on `core-fixes` by bfc20da, "Core: Use the partition
  specs of the metadata a commit applies to". The filter managers and the
  rewrite now look specs up in the metadata each commit attempt applies
  to, as the merge managers already did. Its tests are the
  `*WithConcurrentSpecChange` cases in `TestDeleteFiles`, `TestOverwrite`,
  `TestReplacePartitions`, `TestRowDelta` and `TestRewriteManifests`.
- **Removed with the fix:** the test,
  `aStaleHandleFailsOnAManifestInANewerSpec`, and the workarounds in
  `TestCatalogFaultProperties`: `staleSpecs`, which turned the exception
  into a rejection for merge appends, deletes and row deltas, and the
  `rewriteManifests` op's catch.
- **Canary:** `aStaleHandleCommitsOnAManifestInANewerSpec`, for each
  commit above but the row delta.

### C5. Rewriting manifests fails on a table without a current snapshot

Details: [iceberg-issues/C5.md](iceberg-issues/C5.md).

`rewriteManifests` threw a `NullPointerException` when the table had no
current snapshot, either because it never had one or because a replace
left it with none after the handle was loaded.
`BaseRewriteManifests.apply` dereferenced the current snapshot of the
metadata it commits on.

- **Upstream:** PR #16645 (open) makes the same change, as part of
  branch support for `RewriteManifests`.
- **Fork:** fixed on `core-fixes` by f723a52, "Core: Rewrite the manifests
  of a table without a current snapshot". With no current snapshot, the
  rewrite has no manifests to rewrite. It commits a snapshot without
  manifests, as it commits a snapshot that keeps every manifest when it
  has nothing to rewrite, and as an empty append does. (Committing nothing
  would need a way for a `SnapshotProducer` to skip its commit, decided
  again on each retry.) Its tests are `testRewriteManifestsWithoutSnapshot`
  and `testRewriteManifestsWithConcurrentReplace` in
  `TestRewriteManifests`.
- **Removed with the fix:** the test,
  `aRewriteOfManifestsFailsOnATableWithoutASnapshot`, and the workarounds
  in `TestCatalogFaultProperties`: it didn't generate a rewrite for a
  table its model said had no snapshot, and its `rewriteManifests` op
  caught the exception from a concurrent replace.
- **Canary:** `aRewriteOfManifestsRunsOnATableWithoutASnapshot`, for both
  cases.

### C6. A repeated cherry-pick leaves a table it can't plan

Details: [iceberg-issues/C6.md](iceberg-issues/C6.md).

Cherry-picking a snapshot a second time, once its earlier pick had been
expired, added the snapshot's data files again at a new sequence number.
Once one of those files had a deletion vector, planning failed: "DV data
sequence number (5) must be greater than or equal to data file sequence
number (7)".

- **Cause:** `CherryPickOperation` finds an earlier pick through the
  `source-snapshot-id` (or published `wap.id`) of the current snapshot's
  ancestors, and the expiry removed the ancestor that carried it.
- **Fork:** fixed on `core-fixes` by 724608a, "Core: Refuse a cherry-pick
  repeated after its earlier pick expired". The pick refuses data files
  already in the table when an expiry may have removed an earlier pick:
  the oldest remaining ancestor is newer than the picked snapshot, or the
  table is v1. Its tests are in `TestWapWorkflow`.
- **Removed with the fix:** the test,
  `aCherryPickRepeatedAfterAnExpiryLeavesATableItCannotPlan`, with
  `TestIcebergCoreIssues` (the last of its tests; the class came back with
  the canaries), and the workaround,
  `TestInlineDifferentialProperties.files`'s comparison of a planning
  failure as the string "fails: ...".
- **Canary:** `aCherryPickRepeatedAfterAnExpiryIsRefused`.

### C7. The all_* metadata tables miss the row ids of an upgraded file

Details: [iceberg-issues/C7.md](iceberg-issues/C7.md).

The `all_*` metadata tables read every snapshot's manifest list and kept
one copy of each manifest, whichever they read first:
`BaseAllMetadataTableScan.reachableManifests` filled a `HashSet` from a
`ParallelIterable`. A manifest carried across a v3 upgrade has no
`first_row_id` in a list written before the upgrade. So `all_data_files`
could report no row id for a data file that has one, and which copy it
reported could vary between runs.

- **Fork:** fixed on `core-fixes` by 2779515, "Core: Keep the row ids of
  upgraded manifests in all_* metadata tables". The scan keeps, for each
  manifest path, the copy with an assigned `first_row_id`. Its test is
  `TestRowLineageAssignment.testAllDataFilesAfterUpgrade`, which plans on
  one thread so the lists are read oldest first.
- **Removed with the fix:** the test,
  `allDataFilesMissesTheRowIdsOfAFileCarriedAcrossAnUpgrade`, and the
  workaround, `TestInlineDifferentialProperties.metadataTable`'s mask of
  `first_row_id` in the `all_*` tables.
- **Canary:** `allDataFilesHasTheRowIdsOfAFileCarriedAcrossAnUpgrade`.

### C8. A deletion vector older than its data file leaves a table Iceberg can't plan

Details: [iceberg-issues/C8.md](iceberg-issues/C8.md).

A row delta that does not validate its referenced data files can commit a
deletion vector for a file that is not live where it commits: through a
stale handle, or for a file only staged. A later commit that adds that
file, a cherry-pick of the snapshot that has it, gives the file a newer
data sequence number than its deletion vector, and planning the branch
fails: "DV data sequence number (5) must be greater than or equal to data
file sequence number (6)". The symptom is C6's, by another path: the pick
is a first pick, so C6's fix does not apply.

- **Cause:** `DeleteFileIndex.findDV` throws for a deletion vector whose
  data sequence number is below its data file's. The spec says when a
  deletion vector must apply, not that this state is an error. Nothing
  stops the commits that make it.
- **Found by:** `TestInlineDifferentialProperties`, 2026-10-18, at try
  999 of a 6,000-try run on the fork (core-fixes included); planning
  failed in both catalogs alike. Reproduces on 1.12.0 and on main at
  `524fe9e` (the files involved are unchanged at `9bbee07`).
- **Upstream:** not reported. Maintainers oppose skipping such a DV in
  planning, which this fix's first part does; the spec requires writers to
  remove a removed data file's DVs (see C8.md).
- **Fork:** fixed on `core-fixes` by 1d46241, "Core: Skip a DV older than
  its data file, and refuse to add a data file a DV names". Planning skips
  such a DV with a warning, as the spec's rule implies, and a commit that
  adds a data file whose path a live DV names is refused. Its tests are
  in `TestWapWorkflow`, `TestFastAppend` and the delete-index tests.
- **Removed with the fix:** the workaround,
  `TestInlineDifferentialProperties.files`'s comparison of a planning
  failure with this message as "fails (C8): ...".
- **Canary:** `aDataFileADeletionVectorNamesIsNotAddedAgain`.

### C9. A create-or-replace replaces a table created since it began with a different one

Details: [iceberg-issues/C9.md](iceberg-issues/C9.md).

A create-or-replace transaction that began without its table, on a
metastore catalog, committed the new table it built over one another
writer created before its commit refreshed the table. The table took the
transaction's UUID and lost the created table's history; neither order of
the two commits gives that. When the create landed after the refresh, the
commit failed with `AlreadyExistsException` instead (A2), as it always
does on REST.

- **Cause:** `BaseTransaction.commitReplaceTransaction` commits the
  metadata it built at the start over whatever the refresh found, and a
  transaction that began without a table has no UUID to check the refreshed
  table against.
- **Found by:** `TestCatalogFaultProperties`, 2026-10-19, in both its
  properties (tries 8,202 and 18,447 of 30,000-try runs), shrunk to a
  create-or-replace preempted by a create of the same table. Reproduces on
  `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by b7a2abd, "Core: Fail a
  create-or-replace when its table was created since it began". When the
  refresh finds a table where the transaction began without one, the
  commit fails with `AlreadyExistsException`, as it does when the create
  lands later. Its tests are
  `TestReplaceTransaction.testCreateOrReplaceTransactionWithConcurrentCreate`
  and `CatalogTests.testCreateOrReplaceTransactionConcurrentCreate`, which
  expected this all along but ran only on REST catalogs; it now runs on
  every catalog, `FileIOCatalog`'s modes in `TestLocalCatalog` included.
- **No workaround** to remove: the fuzzer's model expected a serial
  outcome.
- **Canary:** `aCreateOrReplaceKeepsATableCreatedSinceItBegan`.

### C10. An expiry that retries after a conflict fails on what its first attempt removed

Details: [iceberg-issues/C10.md](iceberg-issues/C10.md).

`ExpireSnapshots` kept the snapshots its earlier attempts chose to remove
when it retried after a `CommitFailedException`. If another writer had
expired them in between, the retry failed with `IllegalArgumentException:
arraySize cannot be negative`; if another writer had tagged one, with
"Cannot expire ... Still referenced by refs".

- **Cause:** `RemoveSnapshots.internalApply` adds each attempt's choice to
  `idsToRemove`, the set of ids the caller named, and a retry starts from
  it.
- **Found by:** `TestCatalogFaultProperties`, 2026-10-19 (try 13,678 of a
  30,000-try run): an expiry with metadata cleanup, preempted by another
  writer's expiry of the same table. Reproduces on `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by 8900018, "Core: Work out what an expiry
  removes on the metadata each attempt commits on". Each attempt works out
  what to remove on its own metadata: the snapshots it has that the caller
  named or that it does not retain. Its tests are
  `TestRemoveSnapshots.testRetryAfterConcurrentExpiry` and
  `testRetryAfterConcurrentTag`.
- **No workaround** to remove: the fuzzer counted the exception as
  unexpected.
- **Canary:** `anExpiryRetriesAfterAConcurrentExpiry`.

### C11. An append commits files of a partition spec another writer removed

Details: [iceberg-issues/C11.md](iceberg-issues/C11.md).

An expiry that cleans expired metadata removes the specs no remaining
snapshot uses. A commit that had added files of such a spec failed with a
`NullPointerException` if the spec went before its attempt. If it went
between two attempts, the retry committed the first attempt's manifest:
a snapshot whose manifest names a spec the table does not have, which no
scan can read. An appended manifest of the spec was committed as it was.

- **Cause:** a file's spec is checked when it is added, against the
  handle's metadata. Each attempt looks it up again in the refreshed
  metadata without a check, and a reused or appended manifest's spec is
  not looked up at all.
- **Found by:** `TestCatalogFaultProperties`, 2026-10-20 (try 26,798 of a
  30,000-try run): a merge append through a handle loaded before another
  writer partitioned the table and expired with metadata cleanup.
  Reproduces on `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by 69e83ef, "Core: Fail a commit of files
  whose partition spec was removed concurrently". The commit fails with
  `ValidationException` when its metadata lacks the spec of a file it
  writes (`SnapshotProducer.specForNewFiles`) or of a manifest of the new
  snapshot. Its tests are in `TestFastAppend`, `TestMergeAppend` and
  `TestRowDelta` (`*ConcurrentSpecRemoval`). A follow-up, a98495281a,
  looks up each deletion vector's spec before C26's check of concurrent
  deletion vectors reads it (a v3 row delta after a replace and an expiry
  failed there with a `NullPointerException`; soak p27-s). On a REST
  catalog the window between the client's attempt and the server's commit
  stays open (see C11.md).
- **No workaround** to remove: the fuzzer counted the exception as
  unexpected.
- **Canary:** `anAppendNeverCommitsFilesOfARemovedSpec`, and
  `aDeletionVectorOfARemovedSpecFailsCleanly` for the follow-up.

### C12. An expiry follows the GC and retention settings its table had when it was created

Details: [iceberg-issues/C12.md](iceberg-issues/C12.md).

`ExpireSnapshots` checked `gc.enabled`, and read the table's retention
defaults (`history.expire.*`), when it was created. Each attempt follows
the retention of the refs in the metadata it commits on, but kept the
table settings from creation: an expiry created before another writer
disabled GC deleted files anyway, and one created before another writer
raised the table's retention expired snapshots the new retention keeps.

- **Cause:** the `RemoveSnapshots` constructor reads the settings from
  `ops.current()`; `internalApply` refreshes `base` but not them.
- **Found by:** reading `RemoveSnapshots` while adding retention settings
  to `TestCatalogFaultProperties`, 2026-10-20. The fuzzer's model does not
  follow snapshot history, so it cannot see this. Reproduces on
  `InMemoryCatalog`.
- **Upstream:** PR #17791 (open) checks `gc.enabled` on each attempt, and
  changes what it gates; the retention part is not reported.
- **Fork:** fixed on `core-fixes` by 0824e0d, "Core: Read an expiry's GC and
  retention settings on each attempt's metadata". Its tests are
  `TestRemoveSnapshots.testRetentionRaisedSinceCreated`,
  `testRefAgeSetSinceCreated` and `testGcDisabledSinceCreated`.
- **No workaround** to remove.
- **Canary:** `anExpiryFollowsSettingsChangedSinceItWasCreated`.

### C13. An expiry that committed reports a failure when its file cleanup fails

Details: [iceberg-issues/C13.md](iceberg-issues/C13.md).

`ExpireSnapshots.commit()` cleans up the expired files after it commits.
If reading the table back failed, or the reachable cleanup could not read
a manifest list, the exception escaped `commit()`: the caller was told an
expiry that committed had failed, and one that retried left the expired
files behind.

- **Cause:** `RemoveSnapshots.commit` runs `cleanExpiredSnapshots` after
  the commit loop, outside any handler; `SnapshotProducer` logs such
  failures instead.
- **Found by:** `TestCatalogFaultProperties`, 2026-10-20 (try 3,172 of a
  30,000-try run of `faultyStorageNeverMisreportsACommit`): an expiry
  whose commit landed failed when reading the catalog back failed. The
  fuzzer saw it once an expiry could remove a ref its model follows.
  Reproduces on `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by 7f3708a, "Core: Let an expiry that
  committed stand when its file cleanup fails", and 078b3c69b4, "Core: Let
  an expiry stand when the table it reads back cannot load its snapshots"
  (2026-11-20). A table read back lazily (a REST catalog's refs mode, or
  FileIOCatalog with paged history) loads its other snapshots when asked.
  The cleanup asked after the refresh, outside the first fix's handler:
  round p19-r0's faultB2.3 and faultB2.4, where a lost page failed an
  expiry that had committed. Its tests are
  `TestRemoveSnapshots.testCommittedExpiryWhoseRefreshFails`,
  `testCommittedExpiryWhoseCleanupFails` and
  `testCommittedExpiryWhoseSnapshotsCannotBeReadBack`.
- **No workaround** to remove.
- **Canary:** `anExpiryThatCommittedDoesNotFailOnItsCleanup`.

### C14. A cherry-pick of a snapshot expired since it was picked fails with a NullPointerException

Details: [iceberg-issues/C14.md](iceberg-issues/C14.md).

A cherry-pick checks that its snapshot exists when it is set up. If
another writer expired it before the pick committed, as an expiry does a
staged snapshot that no ref holds, the attempt failed with a
`NullPointerException`: in `WapUtil.validateWapPublish` for a pick that
adds the snapshot's files, or committing a null snapshot for a
fast-forward.

- **Cause:** `CherryPickOperation.apply()` refreshes the table but keeps
  the snapshot it looked up when the pick was set up.
- **Found by:** `TestCatalogFaultProperties`, 2026-10-20 (try 25,453 of a
  30,000-try run): a cherry-pick preempted by an expiry of the table.
  Reproduces on `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by b1f2e01, "Core: Fail a cherry-pick of a
  snapshot expired since it was picked": `apply()` fails with
  `ValidationException` when the refreshed table lacks the snapshot. Its
  tests are `TestWapWorkflow.testCherrypickOfASnapshotExpiredSincePicked`
  and `testFastForwardToASnapshotExpiredSincePicked`.
- **No workaround** to remove.
- **Canary:** `aCherryPickOfASnapshotExpiredSincePickedFailsCleanly`.

### C15. An expiry in a transaction deletes files before the transaction commits

Details: [iceberg-issues/C15.md](iceberg-issues/C15.md).

An expiry in a transaction deleted the files of the snapshots it removed
when it was committed to the transaction. If the transaction failed,
those snapshots stayed without their manifest lists; if it retried after
a concurrent tag, the retry kept the tagged snapshot, whose files were
gone.

- **Cause:** `BaseTransaction.expireSnapshots()` lost its deferred
  `deleteWith` in #13631 (1.10.0), and the deferral it had did not
  handle a failed or retried transaction either.
- **Found by:** the review of Iceberg's commit retry paths, 2026-10-20.
  Reproduces on `TestTables`.
- **Fork:** fixed on `core-fixes` by 44fce44, "Core: Clean up a transaction's
  expired files once the transaction commits". Its tests are
  `TestRemoveSnapshots.testTransactionExpiryDeletesNothingWhenTheTransactionFails`
  and `testTransactionExpiryRetriedAfterConcurrentTag`.
- **No workaround** to remove.
- **Canary:** `aTransactionsExpiryDeletesFilesOnlyOnceItCommits`.

### C16. A rollback undoes another writer's rollback, or fails with an NPE when its target expires

Details: [iceberg-issues/C16.md](iceberg-issues/C16.md).

`rollbackTo` checked that its target was an ancestor of main only when
called. After another writer rolled main back further, the rollback
moved main forward again. A target expired in between failed
`rollbackTo` and `setCurrentSnapshot` with a `NullPointerException`.

- **Cause:** `SetSnapshotOperation.apply()` checks ancestry again only
  for `rollbackToTime`, and returns a null snapshot for an expired
  target.
- **Found by:** the review, 2026-10-20. Reproduces on `TestTables`.
- **Fork:** fixed on `core-fixes` by 14d869e, "Core: Check a rollback's target
  on each attempt". Its tests are in `TestSnapshotManager`
  (`*Concurrent*`).
- **No workaround** to remove.
- **Canary:** `aRollbackDoesNotUndoAConcurrentRollbackPastIt`.

### C17. Location and partition statistics updates fail after one concurrent commit

Details: [iceberg-issues/C17.md](iceberg-issues/C17.md).

`UpdateLocation`, for tables and views, refreshed once before its
retries, and `UpdatePartitionStatistics` committed once without a
refresh, so one concurrent commit failed them with
`CommitFailedException`.

- **Cause:** neither refreshes per attempt, as `SetStatistics` does since
  #15148.
- **Found by:** the review, 2026-10-20. PR #18204, open, fixes the
  partition statistics part.
- **Fork:** fixed on `core-fixes` by b0669b6, "Core: Refresh location and
  partition statistics updates on each attempt". Its tests are in
  `TestSetLocation`, `TestSetPartitionStatistics` and
  `TestInMemoryViewCatalog`.
- **No workaround** to remove.
- **Canary:** `aLocationUpdateRetriesOnARefreshedTable`.

### C18. A replace of partitions, an overwrite checking its filter, or a merge of appended manifests fails with an NPE on a removed spec

Details: [iceberg-issues/C18.md](iceberg-issues/C18.md).

Three paths looked up the spec of a commit's files before C11's checks,
and failed with a `NullPointerException` when another writer had
removed it: `ReplacePartitions`, `OverwriteFiles` with
`validateAddedFilesMatchOverwriteFilter`, and the merge of appended
manifests.

- **Cause:** `MergingSnapshotProducer.dataSpec()` and the manifest merge
  managers look the spec up without a check.
- **Found by:** the review, 2026-10-20, of the paths C11 left.
- **Fork:** fixed on `core-fixes` by 4692c71, "Core: Fail cleanly on a removed
  spec in replace, overwrite and merge paths", with C11's
  `specForNewFiles`. Its tests are in `TestReplacePartitions`,
  `TestOverwrite` and `TestMergeAppend` (`*ConcurrentSpecRemoval`).
- **No workaround** to remove.
- **Canary:** `aReplaceOfPartitionsOfARemovedSpecFailsCleanly`.

### C19. A sort order replaced after another writer renamed its column fails with an NPE

Details: [iceberg-issues/C19.md](iceberg-issues/C19.md).

`ReplaceSortOrder` binds its fields to the schema it is created with.
After a concurrent rename of a sort column, the metadata builder looked
the old name up in the new schema, and the commit failed with a
`NullPointerException`.

- **Cause:** `TableMetadata.freshSortOrder` maps fields by name from the
  order's schema to the current one.
- **Found by:** the review, 2026-10-20. Reproduces on `TestTables`.
- **Fork:** fixed on `core-fixes` by 7e4517f, "Core: Bind a replaced sort order
  to the schema each attempt commits on", by field id, as a REST server
  binds it. Its tests are in `TestSortOrder` (`*AfterConcurrent*`).
- **No workaround** to remove.
- **Canary:** `aSortOrderReplacedAfterARenameDoesNotFail`.

### C20. A row delta whose starting snapshot expired fails with IllegalArgumentException

Details: [iceberg-issues/C20.md](iceberg-issues/C20.md).

A row delta's check that its starting snapshot is an ancestor of the
branch runs on each attempt's metadata, but failed with
`IllegalArgumentException`, as for a bad argument, when another writer
had expired the snapshot or rolled the branch back past it.

- **Cause:** the check uses `Preconditions.checkArgument`.
- **Found by:** the review, 2026-10-20. Reproduces on `TestTables`.
- **Fork:** fixed on `core-fixes` by b967a0a, "Core: Fail a row delta whose
  starting snapshot is gone with ValidationException". Its test is
  `TestRowDelta.testValidateFromSnapshotExpiredConcurrently`.
- **No workaround** to remove. (A4's `IllegalArgumentException` is a
  different check, which upstream chose and tests.)
- **Canary:** `aRowDeltaFromAnExpiredSnapshotFailsValidation`.

### C21. Ref and spec removals applied to newer metadata lose a concurrent commit or remove a spec in use

Details: [iceberg-issues/C21.md](iceberg-issues/C21.md).

A REST server, and `FileIOCatalog.commitTransaction`, apply a commit's
updates to the table's current metadata, checked by the requirements
`UpdateRequirements` derives. A ref removal required nothing, so a
branch rename racing a commit to the branch lost the commit. A spec or
schema removal required every branch but main, so a commit of old-spec
files to main that landed first left the table unscannable.

- **Cause:** no requirement for `RemoveSnapshotRef`; `requireNoBranchesChanged`
  skips main (#10755).
- **Found by:** the review, 2026-10-20. Reproduces through
  `CatalogHandlers` on `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by 517c1c4, "Core: Require the refs that ref
  and spec removals depend on". Its tests are in `TestUpdateRequirements`.
- **No workaround** to remove. Bug 69's check covers the opposite order
  in `FileIOCatalog`.
- **Canary:** `removalsAppliedToNewerMetadataRequireTheirRefs`.

### C22. A snapshot removal applied to newer metadata drops a ref set since

Details: [iceberg-issues/C22.md](iceberg-issues/C22.md).

Removing snapshots from metadata also removes the refs that point to
them. Applied to newer metadata, an expiry's removal dropped a tag
another writer had created on an expired snapshot, or main after a
rollback to one.

- **Cause:** `TableMetadata.Builder.removeSnapshots` drops dangling refs,
  and no requirement can say that no new ref points to a snapshot.
- **Found by:** the review, 2026-10-20. Reproduces through
  `CatalogHandlers` on `InMemoryCatalog`.
- **Upstream:** reported in a comment on #6710 (2025-11) and in a dev@
  thread (2026-02), with no fix or decision.
- **Fork:** fixed on `core-fixes` by a2a7847, "Core: Fail to apply the removal
  of a snapshot that a ref points to", with
  `RetryableValidationException`, which a REST client retries. Its test is
  `TestTableMetadata.testRemovingAReferencedSnapshotIsRetryable`.
- **No workaround** to remove.
- **Canary:** `aRemovalAppliedToNewerMetadataKeepsAConcurrentTag`.

### C23. A replace transaction drops what other writers committed since it began

Details: [iceberg-issues/C23.md](iceberg-issues/C23.md).

A replace transaction committed the replacement it built from the table
as it began over whatever the table had become, dropping other writers'
commits to main and to other branches, tags, properties (such as
`gc.enabled=false`) and format upgrades (downgrading the table), and
bringing back expired snapshots (C3). Upstream holds that a replace
wins without a conflict check (rdblue, on PR #16289), but that it must
keep the table's history, and that erasing a concurrent change "as
though the concurrent commit never happened" is a bug.

- **Cause:** `BaseTransaction.commitReplaceTransaction` commits the
  replacement as built; it can't build it again.
- **Found by:** the review of 2026-10-20; fileio-catalog had accepted it
  as A1.
- **Fork:** fixed on `core-fixes` by 29566e9, "Core: Rebuild a replace on
  a table changed since it began, or fail". As in PR #16943, the table
  builder passes a function that builds the replacement, and the
  transaction rebuilds it on the refreshed table and applies its updates
  again. Where it can't do so exactly (another schema, spec, sort order
  or format version; an update that commits once), it fails with
  `CommitFailedException`, where #16943 commits the replacement as it
  began. Two `CatalogTests` racing-replace cases expect the failure
  outside REST. Tests in `TestReplaceTransaction` and `CatalogTests`.
- **Workaround removed:** `TestCatalogFaultProperties` modeled a replace
  as the table the transaction saw when it began; it now models the
  table as the replace commits over it.
- **Canary:** `aReplaceKeepsWhatOtherWritersCommittedSinceItBegan`.

### C24. A commit that removes a data file keeps its deletion vector

Details: [iceberg-issues/C24.md](iceberg-issues/C24.md).

In a v3 table, a commit that removes a data file removes its deletion
vector too. The filter's check of which delete manifests to open looked
at the partitions of explicitly deleted files first, and only without
them at the removed data files, so it skipped the DV's manifest when it
lay outside those partitions: a row delta that also removes a delete
file of another partition, or a commit retried after another writer
merged the DV's manifest into a new one (the first attempt's dropped DV
counts as an explicit delete without a partition).

- **Cause:** `ManifestFilterManager.canContainDroppedFiles` returns the
  partition check before it reaches `removedDataFilePaths` (#13222,
  1.10.0).
- **Found by:** `TestCatalogFaultProperties`, 2026-10-21 (round 9, try
  8,582 of a 30,000-try run): a delete retried after a concurrent row
  delta merged delete manifests. Reproduces on `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by 7f88e98, "Core: Remove a removed data
  file's deletion vector from any delete manifest", which takes PR
  #18197's first commit and its test. It leaves out the second, which
  also rewrites a delete manifest just to drop delete files older than
  every live data file: #11131 stopped that on purpose, as not needed for
  correctness, and the maintainers held to it on #10962 (decided
  2026-10-24). Its tests are `TestManifestFilterManager` and
  `TestRowDelta.test*TheFilesDV`.
- **No workaround** to remove.
- **Canary:** `aRemovedDataFilesDeletionVectorIsRemovedOnRetry`.

### C25. A rewrite with an older data sequence number drops a delete it still needs

Details: [iceberg-issues/C25.md](iceberg-issues/C25.md).

A commit drops the delete files older than the minimum data sequence
number of the live data files. It took that minimum over the data
manifests it kept, not over the files it adds. A `RewriteFiles` that
commits its files with an older data sequence number (Spark's
`rewrite_data_files` does by default) can need a delete newer than that.
When no kept data file is older than the delete, the delete is dropped
and the rows it deleted come back. A retry gets there more easily: a
concurrent commit that removes the last older data file is enough.

- **Cause:** `MergingSnapshotProducer.apply`'s age-off minimum leaves out
  the new data files (#1105, 0.9.0; the rewrite's data sequence number
  is from #3480, 0.13.0).
- **Found by:** the review of the conflict-encoding plan, 2026-10-24.
  Iceberg's retry is that work's test oracle, and this case makes the
  retry wrong. Reproduces on `InMemoryCatalog` with a single writer.
- **Fork:** fixed on `core-fixes` by 0e0e9bb, "Core: Keep the deletes a
  rewrite's older-sequence data files still need", which takes the
  age-off half of PR #10962. Its test is
  `TestRewriteFiles.testRewriteWithOldSequenceNumberKeepsTheDeletesAfterIt`.
- **No workaround** to remove: the fuzzers' rewrites never set a data
  sequence number.
- **Canary:** `aRewriteWithAnOlderSequenceNumberKeepsTheDeletesItNeeds`.

### C26. A row delta whose conflict filter misses a file commits a second deletion vector for it

Details: [iceberg-issues/C26.md](iceberg-issues/C26.md).

A row delta that adds a deletion vector for a data file checks that no
commit since it began added one for the same file: two DVs for one file
make every scan of the table fail. The check read only the delete
manifests and entries that the operation's conflict detection filter
matches, which bounds the rows it read and need not cover the files it
adds DVs for. A concurrent DV outside the filter got through, and the
commit added a second.

- **Cause:** `MergingSnapshotProducer.validateAddedDVs` filters by the
  conflict detection filter: its entries since #11495 (1.8.0), its
  manifests too since #15653 (1.11.0).
- **Found by:** `TestRebaseProperties`, 2026-10-25, whose merge row delta
  had a conflict filter for the wrong partition (the fuzzer's Bug 77):
  Iceberg's own retry committed the second DV.
- **Upstream:** PR #15966 reported it with a fix, and was closed by the
  stale bot unreviewed; #17206 (open) asks to read such tables, which
  maintainers oppose.
- **Fork:** fixed on `core-fixes` by 04a2388, "Core: Check for concurrent
  deletion vectors outside the conflict filter", which scopes the check by
  the partitions of the commit's own DVs. Its test is
  `TestRowDelta.testConcurrentDVOutsideTheConflictDetectionFilter`.
- **No workaround** to remove: the fuzzer's scans now include column stats.
- **Canary:** `aConcurrentDvOutsideTheConflictFilterIsCaught`.

### C27. A handle to a dropped table fails with an NPE once it has reported the drop

Details: [iceberg-issues/C27.md](iceberg-issues/C27.md).

After another process drops a table, a handle's refresh throws
NoSuchTableException and clears the handle's metadata location. The
metastores' operations (Hive, JDBC, Glue, Nessie, Dell ECS) report a
missing table only while they have one, so the handle's next refresh
takes the table for one not created yet and leaves it no metadata, and
its next update fails with a NullPointerException. Views alike.

- **Cause:** `BaseMetastoreTableOperations.refresh` (and
  `BaseViewOperations.refresh`) clear the location that `doRefresh`
  tells a drop by; #1553 (0.10.0) meant the next refresh to fail again.
- **Found by:** `TestCatalogFaultProperties`, 2026-10-25 (fileio-catalog's
  Bug 78): an expiry's file cleanup swallowed the first exception (C13's
  fix lets it), and the writer's next update hit the NPE.
- **Fork:** fixed on `core-fixes` by 628063f, "Core: Keep failing on a
  dropped table after the first refresh says so". Its tests are
  `TestJdbcCatalog.testHandleToADroppedTableKeepsFailing` and
  `TestJdbcViewCatalog.testHandleToADroppedViewKeepsFailing`.
- **No workaround** to remove: `LogCatalog`'s table operations fixed their
  own refresh (Bug 78), and keep it, so they work on stock Iceberg.
- **Canary:** `aHandleToADroppedTableKeepsFailingWithNoSuchTable`, on
  table operations of its own that report a drop as Hive's and JDBC's do.

### C28. A JDBC commit whose UPDATE committed but whose reply was lost is reported as failed

Details: [iceberg-issues/C28.md](iceberg-issues/C28.md).

`JdbcClientPool` runs a statement again after its connection fails (since
#10140, 1.6.0, on SQLStates 08000/08003/08006/08007/40001). A commit's
UPDATE that committed but whose reply was lost then matches no row, and
JDBC reports a conflict: a CommitFailedException, cleanable, so once
Iceberg's retries are spent the cleanup deletes the files of the commit
the table now is; with retries left, the retry finds its own snapshot and
may move the branch back over another writer's commit. A connection that
fails on both runs, or a create whose INSERT reply was lost, fails with an
UncheckedSQLException though it may have committed.

- **Cause:** a conditional UPDATE is run again without knowing whether
  the first run committed; JDBC never checked a commit's status.
- **Found by:** a review of JDBC's commit path, 2026-11-03, for
  catalog-bench's JDBC baseline. Reported upstream two days before,
  #18743, with PR #18745 for the zero-row UPDATE.
- **Fork:** fixed on `core-fixes` by d69176a, "Core: Check a JDBC commit's
  status when its statement's outcome is unclear": a zero-row UPDATE
  checks the commit's status strictly (as #18745), and a statement whose
  connection fails on every run checks it as the metastores do (unknown
  unless the table names the file). Its tests are four in
  `TestJdbcCatalog`. Views, renames, drops and unregisters are left.
- **No workaround** to remove: FileIOCatalog does not use JDBC.
- **Canary:** `aJdbcCommitWhoseReplyIsLostCommits`, Iceberg's JdbcCatalog
  on SQLite (test dependency `sqlite-jdbc`).

### C29. A load racing a drop with purge reports a missing metadata file

Details: [iceberg-issues/C29.md](iceberg-issues/C29.md).

A metastore's refresh reads the table's metadata location from the
catalog, then the file. A drop with purge, or a commit that deletes old
metadata files (`write.metadata.delete-after-commit.enabled`), can land
between the two and delete the file; the refresh then throws
NotFoundException, which `refreshFromMetadataLocation` doesn't retry.
The caller gets a lost metadata file for a table that was dropped, or
that moved on and is there. Views alike, whose JDBC drop deletes their
files (`gc.enabled`).

- **Cause:** `BaseMetastoreTableOperations.refresh` (and
  `BaseViewOperations.refresh`) take a missing file for a lost one,
  though the catalog may no longer name it. Upstream means
  NotFoundException for a file the catalog still names
  (`CatalogTests.testLoadTableWithMissingMetadataFile`).
- **Found by:** `TestCatalogFaultProperties` found the race in
  fileio-catalog's own catalog (havoc round az-r0, 2026-11-12: Bug 86
  (load racing a purge), and Bug 87 (staged read racing a purge)
  beside it); a search of upstream's record that day showed Iceberg's
  metastores have it too.
- **Fork:** fixed on `core-fixes` by 207fce3, "Core: Read a table's
  location again when its metadata file is missing": a refresh whose
  file is missing calls `doRefresh` once more, which finds the table
  dropped or loads the file the catalog names now; a file still named
  stays NotFoundException. Its tests are three in `TestJdbcCatalog` and
  one in `TestJdbcViewCatalog`, interleaved through the catalog's
  FileIO.
- **No workaround** to remove: `LogCatalog`'s table operations read the
  catalog again themselves (Bug 86), and load a table from a read they
  stage on through `tableOpsAsRead` (Bug 87), so they work on stock
  Iceberg.
- **Canary:** `aRefreshRacingADropWithPurgeFindsTheTableDropped`, on the
  table operations of C27's canary.

### C30. A removal of more snapshots than a table has fails with IllegalArgumentException

Details: [iceberg-issues/C30.md](iceberg-issues/C30.md).

`TableMetadata.Builder.removeSnapshots` sizes the snapshots it keeps as
those it has less the ids it removes. A REST server applies a client's
`remove-snapshots` update to the table's current metadata; after another
expiry removed most of the same snapshots, an update with every id names
more than the table has, and the builder throws IllegalArgumentException
("arraySize cannot be negative"), a bad request, where removing what is
gone changes nothing.

- **Cause:** the sizing assumes every id is the table's
  (`rewriteSnapshotsInternal`), which holds only on the metadata the
  removal was computed on.
- **Reach:** Iceberg's Java client has sent one update per snapshot since
  1.9.1 (#13100, #13647, reverting #12670's bulk update, which users ask
  back), so from it only on a table with no snapshots left; a client that
  sends one update with every id meets it whenever its removal names more
  snapshots than remain.
- **Found by:** fileio-catalog's `ConflictEncodingContract` once expiries
  merged onto changed tables (`fileio.catalog.expiry.merge`, 2026-11-17):
  a merged expiry's record names every id, and the replay check applies it
  through the builder.
- **Fork:** fixed on `core-fixes` by e1853ce, "Core: Remove the snapshots
  a table has when a removal names more": the size is at least zero. Its
  test is `TestTableMetadata.testRemovingMoreSnapshotsThanTheTableHas`.
- **Workaround** in fileio-catalog, which can stay: the replay check
  (`NativeDelta.reference`) removes only the snapshots the table has, as
  native replay does.
- **Canary:** `aRemovalOfMoreSnapshotsThanTheTableHasApplies`, a bulk
  update applied as a REST server does (`CatalogHandlers.updateTable`).

### C31. An expiry cleans up the files of snapshots another writer removed

Details: [iceberg-issues/C31.md](iceberg-issues/C31.md).

`RemoveSnapshots` commits its removal, then deletes the files reachable
only from the snapshots its base has and a refresh of the table lacks,
taking every such snapshot for its own. Another writer's removal is among them
when a REST server applies the expiry's `remove-snapshots` to newer
metadata (the commit has no requirement on the table's snapshots), and,
on every catalog, when it lands between the commit and the cleanup's
refresh. The expiry then deletes the files another writer's expiry kept
(`cleanExpiredFiles(false)`, Spark's action before its own deletes), and,
cleaning incrementally after another writer rolled main back and removed
the snapshot it rolled back from, data files live in the table.

- **Cause:** the cleanup's expired snapshots are the difference of `base`
  and the refreshed table, not the expiry's removal, and incremental
  cleanup takes main's history from `base`. A REST server applying the
  update to newer metadata is the protocol as designed.
- **Found by:** fileio-catalog's Bug 117 (merged expiry cleans stale
  base), 2026-11-17, in its own merged expiries; a check of Iceberg's
  catalogs the next day reproduced it through `RESTCatalogAdapter` and on
  `InMemoryCatalog`, on 1.12.0 and main at `a6bc1f95e3`.
- **Fork:** fixed, `core-fixes` 67a523a: the cleanup runs on the base
  less the snapshots other writers removed, and incrementally only when
  there are none.
- **In fileio-catalog:** an expiry conflicts with another removal since
  its read (Bug 117), which closes the window before the commit for
  FileIOCatalog. The window after it is Iceberg's.
- **Canary:** `anExpiryCleansUpOnlyTheSnapshotsItRemoved`: a swapping
  catalog's two cases raced after the commit.

### C32. A partitions-table row depends on the order its manifests are read

Details: [iceberg-issues/C32.md](iceberg-issues/C32.md).

PARTITIONS takes a partition's `spec_id` and last update from the first
file it reads of the partition's newest snapshot, and reads the
snapshot's manifests in parallel. Where one snapshot adds files of one
partition under two specs (after a rename of a partition field, say, a
merge-on-read commit writes new rows under the current spec and deletes
under the old), two scans of one table can disagree on `spec_id`; where
two snapshots that touch it share a millisecond, on
`last_updated_snapshot_id`.

- **Cause:** `Partition.update` replaces them only for a strictly newer
  commit time, so a tie goes to the first file read, and the reads run
  on the scan's plan executor.
- **Found by:** fileio-catalog's differential fuzzer, round p12-r0p
  (2026-11-17): `spec_id` 0 against 1 between two catalogs' copies of a
  table, and between an inline table and its own serialized copy.
- **Fork:** fixed, `core-fixes` c82e05c: a tie is broken on the
  snapshot's sequence number, its id, then the file's spec id.
- **In fileio-catalog:** the differential oracle plans metadata tables on
  a direct executor (fileio 83513ce), so it compared one reading either
  way.
- **Canary:** `aPartitionsRowIsTheSameInAnyManifestOrder`: a row delta's
  data file and delete file under two specs, read in both orders.

### C33. A JDBC namespace property set fails when another writer sets or removes one of its keys

Details: [iceberg-issues/C33.md](iceberg-issues/C33.md).

`JdbcCatalog.setProperties` reads a namespace's properties, then INSERTs
the keys it did not find and UPDATEs those it did, each statement
committing on its own. Another writer that inserts one of the new keys in
between makes the INSERT fail on the primary key (`UncheckedSQLException`).
One that removes a key to update makes the UPDATE match no row
(`IllegalStateException`), after the INSERT of the set's other keys
committed.

- **Cause:** a read, then two statements in auto-commit mode, with no
  handling of a key inserted or removed since the read.
- **Found by:** catalog-bench's E7 campaign (2026-11-19): 16 namespace
  property updates on JDBC failed with the INSERT's
  `UncheckedSQLException`, 14 of them at 10 times the workload's rate.
  All came in the runs' first 14 seconds, as writers first inserted the
  namespaces' keys; after that every set was an UPDATE.
- **Fork:** fixed, `core-fixes` d4cc466: both statements run in one
  transaction. When either finds the keys changed, the transaction rolls
  back and the set tries again on a fresh read, up to five attempts,
  then fails with `CommitFailedException`.
- **In fileio-catalog:** nothing to work around. FileIOCatalog commits a
  property change as one record, in its writer's form (SPEC.md "Property
  Changes"): versioned, the default, it applies only on the namespace's
  properties as read, and a racing one is retried on a fresh read, up to
  five attempts; by key (`fileio.catalog.property.merge`), it applies
  wherever the namespace exists, its keys after any change of them since,
  in log order. Either way two racing property changes both land whole, as
  JDBC's fixed transaction makes them.
- **Canary:** `aJdbcPropertySetRacingAnotherWriterLandsWhole`: two
  `JdbcCatalog`s on one SQLite database, the second inserting, then
  removing, a key just before the first's write.

### C34. A JDBC namespace create that loses to a concurrent create fails with UncheckedSQLException

Details: [iceberg-issues/C34.md](iceberg-issues/C34.md).

`JdbcCatalog.createNamespace` checks that the namespace is absent, then
INSERTs its properties. Of two creates that both pass the check, the
second INSERT fails on the primary key, an `UncheckedSQLException` (a 500
from a REST server), where a create that finds the namespace gets
`AlreadyExistsException`.

- **Cause:** a check, then an INSERT, with no handling of the key's
  violation.
- **Found by:** reading `createNamespace` while recording C33
  (2026-11-19). Upstream already had it: #18759.
- **Fork:** fixed, `core-fixes` 584bcfd, which takes #18760: a failed
  INSERT checks again whether the namespace exists, and throws
  `AlreadyExistsException` if it does. The fork does so only for an
  INSERT that failed on the key, so that a create whose connection was
  lost after its INSERT committed isn't reported as losing to another.
- **In fileio-catalog:** nothing to work around. FileIOCatalog's create
  retries on a fresh read, which finds the namespace.
- **Canary:** `aJdbcNamespaceCreateLosingARaceReportsItExists`: two
  `JdbcCatalog`s on one SQLite database, the second creating the
  namespace between the first's check and its INSERT.

### C35. A transaction retried after a conflict counts its delete files twice in the snapshot summary

Details: [iceberg-issues/C35.md](iceberg-issues/C35.md).

A commit that adds delete files counts each one in its summary as it
writes its delete manifests, and keeps those manifests for its next
attempt. A commit into a transaction cleans up the manifests its snapshot
does not keep, and on a table that merges manifests the new delete
manifest is one of them: it was merged into another. When the
transaction's commit then conflicts, its retry applies each update again,
writes the delete manifests again, and counts every delete file a second
time. The snapshot says it added twice the delete files, bytes and records
it did, and its totals carry the excess to every later snapshot; the
manifests are right. A row delta retried on its own cleans up only once
it has committed, so it counts once.

- **Cause:** `MergingSnapshotProducer.newDeleteFilesAsManifests` clears
  the count only when it invalidates its cache of delete manifests itself,
  not when a cleanup (`cleanUncommitted`) emptied the cache.
- **Found by:** fileio-catalog's rebase oracle, calibration
  p22-cal-unmergeable (2026-11-20): a table transaction (an overwrite,
  then an equality delete) raced by a branch's create. Iceberg's retry of
  it summarized the delete snapshot with two added delete files, the
  catalog's merge of its record with one.
- **Fork:** fixed, `core-fixes` 25bebf2, which takes open PR #17986's
  change: the count is cleared where the delete manifests are written,
  whatever emptied the cache. Its test is
  `TestTransaction.testTransactionRetryCountsItsDeleteFilesOnce`.
- **In fileio-catalog:** nothing to work around. A record the catalog
  merges keeps its writer's summary of one attempt, and the rebase oracle
  compares summaries with Iceberg's retry.
- **Canary:** `aRetriedTransactionCountsItsDeleteFilesOnce`: a
  transaction's equality delete on a table that merges at two manifests,
  raced by a branch's create.

### C36. A transaction retried after a conflict lists an earlier update's manifest with its first attempt's sequence numbers

Details: [iceberg-issues/C36.md](iceberg-issues/C36.md).

A transaction's retry applies each of its updates again on the table as it
is, at sequence numbers above the other writers' commits, so an append's
new manifest comes back under the same path with higher sequence numbers.
A later update of the transaction took its result for that manifest from a
cache keyed by path, with the first attempt's sequence numbers. One that
keeps the manifest unchanged (a `replacePartitions`, an overwrite, a
delete) took it from its filter's cache, so the transaction's two
snapshots list one manifest at two sequence numbers. One that merges it
with others (on a table that merges manifests) took the first attempt's
merged manifest from its merge cache, whenever the commits that caused the
retry left the branch's data manifests as they were (a commit to another
branch, a row delta that only adds delete files), so the merged entries
carry the first attempt's data sequence numbers. On a v2 table the
appended files then read below their own snapshot's sequence number: an
equality delete another writer committed between the attempts applies to
rows the transaction added after it. On v3 and later the fork's fix of C2
(second row-id range on retry) skips both cached results when the commits
that caused the retry added rows, which give the manifest another first
row id; after commits that add none, v3 is exposed as v2 is.

- **Cause:** `ManifestFilterManager.filterManifest` returns its cached
  result for an input manifest equal by path alone, and
  `ManifestMergeManager.createManifest` its cached merge for a bin of
  manifests equal by path alone, whatever sequence numbers the inputs
  have now.
- **Found by:** the filter's case, fileio-catalog's rebase oracle, round
  p26-r0 (2026-11-20): a table transaction (an append, then a partition
  replace) raced by a replace and a rewrite. Its retried record named the
  append's manifest at sequence number 4 in the append's snapshot and 2 in
  the replace's, and the catalog's replay check refused it
  (`ReplayCheckError`). The merge's case, a check of upstream's #19186 and
  #19187 against the fork (2026-12-17). The rebase oracle's transaction
  property can generate it, but compares the catalog with Iceberg's own
  retry, which the catalog falls back to in this shape (a record that adds
  more than one snapshot to a moved table is not merged), so both runs
  carried the same stale numbers.
- **Fork:** fixed, `core-fixes` 1c38c22 (filter) and e492ea5 (merge): each
  cache keeps, with its result, what a commit assigned the inputs (their
  first row ids, sequence numbers and minimum sequence numbers), and
  filters or merges again when they changed, widening C2's check of first
  row ids. Their tests are four in `TestTransaction`: the replace's list
  names the append's manifest at the append's sequence number, the merged
  manifest's entries carry their snapshots' sequence numbers, and, for
  each, a scan reads the appended file without the other writer's
  equality delete. The merge's race the transaction with commits that add
  only deletes, so they fail on v2, v3 and v4 without its fix.
- **In fileio-catalog:** nothing to work around. A commit whose lists give
  a manifest another entry than the pool's, or than another list of the
  commit, as the filter's case does, evicts the table to a metadata file,
  and an update that would add one does not apply (`pool: restates a
  pooled manifest`; SPEC_ML.md "Delta Updates"). The merge's case keeps
  the lists consistent (only the merged manifest's entries are stale), so
  neither rule sees it.
- **Canaries:** `aRetriedTransactionKeepsTheSequenceNumbersOfItsManifests`
  (a delete of another file keeps the append's manifest, which its list
  must name at the append's sequence number) and
  `aRetriedTransactionMergesItsManifestsAtTheirSequenceNumbers` (a delete
  that matches nothing merges the append's manifest, raced by a row delta
  that adds only deletes, on v2 and v3; a scan must read the appended file
  at the append's sequence number).

### C37. Flink's orphan-file job warns of each snapshot without a manifest list

Details: [iceberg-issues/C37.md](iceberg-issues/C37.md).

Flink's `DeleteOrphanFiles` lists the files a table's metadata reaches
(`ListMetadataFiles`), each snapshot's manifest list among them, and emits
a null for a snapshot without one (a v1 snapshot that names its manifests
itself, or one whose list a catalog keeps in its own metadata). Its key
selector then logs a warning with a stack trace for each such snapshot on
each run. The job deletes exactly the orphans either way.

- **Cause:** no null check; `ReachableFileUtil.manifestListLocations`
  has one.
- **Found by:** fileio-catalog's Flink integration tests (`MaintenanceIT`,
  2026-12-01), on inline-list tables, whose snapshots have no list file.
- **Fork:** fixed, `core-fixes` 31a0a67: the listing skips a snapshot's
  missing manifest list.
- **In fileio-catalog:** nothing to work around.
- **Canary:** `MaintenanceIT.deleteOrphanFilesDeletesExactlyTheOrphans`
  (iceberg-fileio-flink-it): the job's key selector logs no warning, in
  every storage mode.

### C38. A metadata-table task rebuilt from JSON leaves the FileIO it loads open

Details: [iceberg-issues/C38.md](iceberg-issues/C38.md).

Flink ships each split of a files, all-manifests or entries table as JSON,
the table's FileIO as its class name and properties. The task parsers load
a new FileIO by name for each task they rebuild, and nothing closes it: not
the task, not its rows' iterable, not Flink's reader. Each split read
leaves a FileIO open until the garbage collector finds it; an `S3FileIO`
holds a client, and its finalizer warns with the stack that made it.

- **Cause:** `FilesTableTaskParser`, `AllManifestsTableTaskParser` and
  `ManifestEntriesTableTaskParser` call `FileIOParser.fromJson` and hand
  the FileIO to a task that never closes it (since 1.7.0, PR #10735).
- **Found by:** fileio-catalog's Flink integration tests on a cluster of
  processes over an S3 store (docs/ENGINE_INTEGRATION.md "Across processes",
  2026-12-02): 206 finalizer warnings from the TaskManagers in one run;
  then on S3 Express, 8 from two splits whose reads a cancelled
  maintenance job cut short, which the fork's first commit missed.
- **Fork:** fixed, `core-fixes` 867bb74 and 47c9fb2: a task the parsers
  rebuild keeps its FileIO's JSON and loads a FileIO for each read of its
  rows, closed when the read ends (its iterable or an iterator of it
  closes, or the rows fail to open); one never read loads none. A task
  planned in the process is unchanged.
- **In fileio-catalog:** nothing to work around. `InlineMetadataFileIO`
  closes the delegate it loads, so the fix reaches the S3 client.
- **Canary:** `TestIcebergCoreIssues.metadataTableTasksRebuiltFromJsonLeaveNoFileIOOpenEach`:
  three rebuilt files-table tasks, read and closed, must not leave a
  FileIO open each. It fails on 1.12.0 with three open.
  `metadataTableTasksOfASplitWhoseReadFailedLeaveNoFileIOOpenEach`: three
  rebuilt as one split's, read as Flink's reader does after the first
  task's manifest is gone (the first read fails, the others never start),
  must not either. It fails on 1.12.0 and on 867bb74 alone with three
  open. Across processes,
  the Flink scenarios' process pass fails a test class whose jobs left an
  `S3FileIO` open (`UnclosedFileIOs`, as for C39).

### C39. Flink's operators leave the catalogs they load open

Details: [iceberg-issues/C39.md](iceberg-issues/C39.md).

Flink ships a catalog loader to each task, and an operator that needs the
catalog loads its own when it opens. Many of Iceberg's never close it: the
dynamic sink's five operators, table maintenance's monitor source,
`ListMetadataFiles` and `DataFileRewriteCommitter`, and, on the client as
the job is built, `TriggerManager`, `DeleteOrphanFiles`' builder and
`FlinkInputFormat`. Each catalog holds its FileIO's clients (or a JDBC
connection pool) until the garbage collector finds it, and a task that
restarts loads another.

- **Cause:** no `close`, or one that leaves the catalog; the monitor
  source's iterator opened the source's loader again for each copy made,
  replacing its catalog unclosed.
- **Found by:** fileio-catalog's Flink integration tests on a cluster of
  processes over an S3 store (2026-12-02): 66 finalizer warnings of
  catalogs' `S3FileIO`s through these operators (and 12 through the
  serializer cache), beside C38's 206.
- **Fork:** fixed, `core-fixes` e6411ed: each operator closes the catalog
  or table loader it loaded; the monitor source's iterator opens a clone
  of the loader when first read and the reader closes it; the client-side
  code loads through a clone it closes, or opens a loader only if it is
  closed. `8d0339e491`, a cherry-pick of #18496 (below), closes the Sink
  V2 aggregator's. The dynamic sink's serializer cache keeps its catalog
  open, as upstream chose (#17437); `CachingTableSupplier`, the sinks'
  opt-in table refresh, still leaves one per writer.
- **In fileio-catalog:** nothing to work around. A FileIOCatalog closes
  the FileIO it loaded when it closes.
- **Canary:** `DynamicSinkIT` and every `MaintenanceIT` scenario
  (iceberg-fileio-flink-it): once the job ends, every catalog it loaded is
  closed, but the serializer cache's (`CountedAtomicFileIO`, which counts
  the stores the job's FileIOCatalogs loaded and have not closed), on the
  MiniCluster; on the cluster of processes, every test class: once it has
  run, the test JVM and each process collect their garbage and run their
  finalizers, and no `S3FileIO` may warn that it was left open, but the
  serializer cache's (`UnclosedFileIOs`).

### C40. Flink's sink loses a writer's last rows when a checkpoint comes between its writers' ends

Details: [iceberg-issues/C40.md](iceberg-issues/C40.md).

Iceberg's v1 Flink sink commits what its writers flush per checkpoint, and
what each writer flushes as its input ends under one id for all of them,
`END_INPUT_CHECKPOINT_ID`. In a bounded job with checkpoints, a checkpoint
between two writers' ends stages the first writer's last files under that
id, and the second writer's last files replace them there: the first
writer's last rows are never committed, and the job ends successfully.

- **Cause:** `IcebergFilesCommitter.writeToManifestUptoLatestCheckpoint`
  replaces a manifest staged under an id it stages again; since #10526
  (1.7.0), which keys the committer's files by the writer's checkpoint id.
- **Found by:** fileio-catalog's Flink integration tests on a cluster of
  processes (2026-12-02): `FailoverIT`'s reference table (Iceberg's
  `JdbcCatalog`) held 1,944 of a restored job's 2,000 rows.
- **Fork:** fixed, `core-fixes` 0372749: a checkpoint's snapshot stages the
  files a writer flushed as its input ended with itself, as before #10526.
- **In fileio-catalog:** nothing to work around; the loss is in the sink,
  whatever catalog it commits to.
- **Canary:** `WritesIT.aBoundedJobWhoseWritersEndApartCommitsEveryRow`
  (iceberg-fileio-flink-it): two writers ending about a second apart,
  checkpoints every 100 ms, every row committed, in every catalog. On the
  fork before the fix, 10 of its 16 jobs in two runs of both passes lost
  rows, and each pass failed in each run.

### C41. A merging commit takes a manifest without live files for data, and keeps delete files no row needs

Details: [iceberg-issues/C41.md](iceberg-issues/C41.md).

A merging commit drops the delete files older than every data file it
keeps, which it finds as the least minimum sequence number of its data
manifests. It counted the manifests without live files too, whose minimum is
the sequence number of the commit that wrote them, though it then leaves
them out of its list. A fast append keeps them, so after a commit that
removed a whole data file and added a delete file at one sequence number
(a row delta's `removeRows` and `addDeletes`), then a fast append, the next
merging commit kept a delete file that applies to no row, which the same
commit dropped on a list without that manifest.

- **Cause:** `MergingSnapshotProducer.apply`'s minimum skips only the
  unassigned minimums of the manifests the commit itself rewrote.
- **Found by:** fileio-catalog's rebase oracle, a local run on 2026-12-03:
  the catalog's merge keeps such manifests where Iceberg's retry drops
  them, and a later commit through Iceberg dropped an equality delete on the
  reference and kept it on the catalog.
- **Fork:** fixed, `core-fixes` bc5f8aa: the minimum skips manifests without
  live files, as the list does.
- **In fileio-catalog:** nothing to work around. The rebase oracle's
  `aDeleteAfterManifestsWithoutLiveFilesDropsTheDeletesNoRowNeeds` is the
  failing try. The merge's model of what a retry drops
  (`Landing.retryChanges`) skips manifests without live files as the fixed
  retry does.
- **Canary:** `aCommitAfterAFastAppendDropsTheDeletesNoRowNeeds`.

### C42. A commit retried after a conflict counts the manifests an earlier attempt replaced

Details: [iceberg-issues/C42.md](iceberg-issues/C42.md).

A merging commit's summary says how many manifests its list replaced
(`manifests-replaced`): those its filter managers rewrote and those its
merge managers folded. Each manager counted them as it wrote a manifest and
kept the count across the producer's attempts, taking it back only when it
cleaned up after the commit. A retry on a table another writer changed
merges a different bin, or no longer finds a manifest an earlier attempt
filtered, so its summary also counted what the earlier attempts replaced:
a merge append whose first attempt merged its table's two manifests and
whose retry merged three said 5; a delete whose first attempt rewrote a
manifest that another writer then rewrote said 2.

- **Cause:** `ManifestMergeManager.createManifest` and
  `ManifestFilterManager.filterManifest` count when they write a result,
  and only `cleanUncommitted` takes the count back, after
  `MergingSnapshotProducer.apply` built the summary; since #15003 (1.11.0).
- **Found by:** a probe of snapshot summaries' manifest counts during
  fileio-catalog's Bug 178 (merged snapshot keeps base's kept), 2026-12-07:
  a merge append rejected once as a conflict and retried by Iceberg said 5,
  its list replaced 3.
- **Fork:** fixed, `core-fixes` 72c5271: each manager counts what the list of
  its last call replaced, results reused from earlier attempts included.
- **In fileio-catalog:** nothing to work around; the catalog never reads
  the count, and a record it merges keeps its writer's count of one attempt.
- **Canary:** `aRetriedCommitCountsTheManifestsItsListReplaced`.

### C43. A new schema or partition spec takes the id of one an expiry removed

Details: [iceberg-issues/C43.md](iceberg-issues/C43.md).

A new schema takes the highest schema id the table has plus one, a new
spec the highest spec id plus one, and table metadata records no highest
id ever assigned for either. An expiry that cleans expired metadata
removes the highest once the table is back on an older schema or spec (a
column added and dropped, a partition field added and removed, a replace
with the first schema), and the next new one takes the removed id:

1. a REST client whose base read the removed schema passes
   `assert-current-schema-id` (and `assert-last-assigned-field-id`, when
   the new schema added no column), so its schema update undoes the
   changes made since: a dropped column comes back, a rename is undone;
   the same for specs;
2. a writer holding files of the removed spec commits them under the new
   spec, whose transform then reads their partition values: a scan of
   their partition misses them, with no error;
3. a REST transaction that removes the highest schema and adds one leaves
   the table unloadable (#18677).

- **Cause:** `TableMetadata.Builder.reuseOrCreateNewSchemaId` and
  `reuseOrCreateNewSpecId` take one past the highest present, and
  `removeSchemas` and `removeSpecs` remove the highest when asked.
- **Found by:** fileio-catalog's Bug 189 (reused schema id regenerates),
  2026-12-08, and a look at what else names schemas and specs by id.
- **Fork:** fixed, `core-fixes` 69ecc4a: table metadata records the
  highest schema and spec ids ever assigned (`last-schema-id`,
  `last-spec-id`), and the builder assigns past them; removal is
  upstream's. A spec change: each field is written only once the highest
  was removed, and reads as the highest present when absent. Published
  2026-12-08 (`atomicio` 992b999415).
- **In fileio-catalog:** Bug 189 (reused schema id regenerates): an
  inline table carries the counters through replay and loads
  (`TableFields`, `InlineTableMetadata.create`), and replay fails the read
  on an update that numbers a new schema or spec at or below the table's
  counter, or lowers one (SPEC_TM.md "Schema and spec id counters").
- **Canary:** `aRemovedSpecOrSchemaIdNeverNamesAnother`.

### C44. A new view version takes the id of one the view's expiry dropped

Details: [iceberg-issues/C44.md](iceberg-issues/C44.md).

A new view version takes the highest version id the view has plus one,
unless it is the same definition as a version the view has, whose id it
takes (a replace with an earlier definition makes that version current
again), and view metadata records no highest id ever assigned. Every
build expires versions past `version.history.num-entries`, keeping the
current version and then the highest: at a history size of 1 with an
earlier version current, it drops the highest, and the next new version
takes its id. The id then names two definitions in the view's life:

1. a REST client's revert to a version it read sends
   `set-current-view-version` with its id and no requirement but the
   view's UUID; a server that another writer's commits reached first sets
   whatever definition holds the id by then current, and the client's
   commit succeeds;
2. a reader that records a view version by id, as the open materialized
   view spec's refresh state does for a materialized view and its source
   views, takes a changed definition for the one it recorded.

- **Cause:** `ViewMetadata.Builder.build` keeps the current version and the
  highest others up to the history size (since #12067, 1.7.2 and 1.8.0),
  and `reuseOrCreateNewViewVersionId` takes one past the highest present.
- **Found by:** C43's write-up, 2026-12-08, from the builder's id rule;
  shown by tests the same day.
- **Fork:** fixed, `core-fixes` 22183ce: view metadata records the
  highest version id ever assigned (`last-version-id`), and the builder
  assigns past it; expiry is #12067's. A spec change: the field is
  written only once the highest expired, and reads as the highest
  present when absent. Published 2026-12-08 (`atomicio` 992b999415).
- **In fileio-catalog:** a view's every commit carries its whole view
  metadata (VIEWS.md V2), so `last-version-id` travels with it and its
  writers, building through the fork's builder, assign no expired id; and
  nothing in the catalog compares Iceberg view version ids: a view update applies only on the
  catalog's own version of the view (VIEWS.md V6), and a writer's base is
  checked by its metadata location, which for an inline view names that
  version. A stale revert fails as a conflict, and Iceberg's retry
  deduplicates by content on a fresh read. `ViewCatalogTests`' two new
  cases run in `TestLocalViewCatalog`'s modes.
- **Canary:** `aViewVersionIdNeverNamesAnotherDefinition`.

### C45. A commit racing a drop with purge reports a missing manifest list

Details: [iceberg-issues/C45.md](iceberg-issues/C45.md).

A commit's attempt refreshes the table, then reads the manifest list and
manifests of the snapshot it builds on. A drop with purge, or another
writer's commit and expiry of that snapshot, can land between the two and
delete the list; the attempt then throws NotFoundException, which the
commit's retry (only on `CommitFailedException`) doesn't catch. The caller
gets a lost file for a table that was dropped, or that moved on and is
there. A table transaction's retry alike (`BaseTransaction.applyUpdates`).

- **Cause:** `SnapshotProducer.commit` and `BaseTransaction.applyUpdates`
  take a missing file for a lost one, though the table may no longer name
  it: C29's race, one read later.
- **Found by:** `TestCatalogFaultProperties` (soak main2-s-3, job
  faultA2.5, 2026-12-14): a pointer writer's row delta on a stale handle
  conflicted on its first attempt (the fork's A1 stages it on the table
  the handle held), and another writer's drop with purge, run as a late
  preemption, landed between its retry's refresh (a pinned read of the
  catalog before the drop) and its read of the parent's manifest list. The
  same race on `JdbcCatalog` showed it is in core.
- **Fork:** fixed on `core-fixes` by e2996b2, "Core: Apply a commit again
  when a file of the table it read is gone": an attempt whose file is
  missing applies once more on a refresh, which finds the table dropped or
  applies on the table as it is now; a transaction's retry the same; a
  file the table still names stays NotFoundException. On `core-perf` it
  shares A1's re-apply. Its tests are four in `TestJdbcCatalog`,
  interleaved through the catalog's FileIO. Published 2026-12-14
  (`atomicio` 30af479f56).
- **No workaround** to remove.
- **Canary:** `aCommitRacingADropWithPurgeFindsTheTableDropped`, on the
  table operations of C27's canary.

### C46. A replace keeps the properties of columns its new schema lacks

Details: [iceberg-issues/C46.md](iceberg-issues/C46.md).

A replace (`TableMetadata.buildReplacement`) keeps the table's
properties, among them those keyed by a column's name
(`write.metadata.metrics.column.<name>`, and the Parquet Bloom filter and
statistics switches) for columns its new schema lacks, and checks
nothing. Iceberg checks the metrics config against the schema on a create
and on every property update, and a schema update renames and drops the
keys with their columns. So after a replace that drops a column with a
metrics mode, every property update of the table, of any key, fails until
the key is removed.

- **Cause:** the replace maps no column property to its new schema, as a
  schema update does, and validates nothing, as a create does.
- **Found by:** `TestRebaseProperties` (soak main6-s-1, job rebase.8,
  2026-12-16): a change of properties by key, which reads the schema only
  if it sets a metrics mode (SPEC.md "Property Changes"), merged after a
  replace that dropped a column with one, where Iceberg's retry of it
  failed on the key (design.md I12). The replace alone on
  `InMemoryCatalog` leaves the key and refuses the next property update.
- **Fork:** fixed on `core-fixes` by 0a2a163, "Core: Drop the properties
  of columns a replace drops": the replace drops the column properties of
  columns its new schema lacks and validates its metrics config as a
  create's. Its tests are two in `TestReplaceTransaction`. Published
  2026-12-16 (`atomicio` 993b024f9c).
- **No workaround** to remove: with the fix, no table's metrics config
  names a column the table lacks, and the rule for changes by key stands.
- **Canary:** `aReplaceDropsTheMetricsModeOfAColumnItDrops`; the soak's
  sample is
  `TestRebaseProperties#aPropertyChangeAfterAReplaceThatDroppedAColumnsMetricsMode`.

### C47. A transaction's expiry deletes files the table it committed into still holds

Details: [iceberg-issues/C47.md](iceberg-issues/C47.md).

A transaction's expiry cleaned up the files of the snapshots it removed
against the transaction's metadata, not the table the catalog committed
it into. A REST server applies the transaction's updates to the table as
it is (`remove-snapshots` carries no requirement), so after another
writer's cherry-pick of a removed snapshot, or a commit to a branch from
it, the cleanup deleted data files and manifests the table holds.

- **Cause:** the expiry reads the table back through the transaction's
  operations, whose `refresh()` returns the transaction's metadata. 1.9.2
  chose its deferred deletes there; 1.10.0 to 1.12.0 delete them there
  before the commit (C15), which hides this; C15's open fix, PR #18738,
  defers them as 1.9.2 did.
- **Found by:** `TestRebaseProperties` (soak main15cim-69f6-s-5, job
  rebase.6, 2026-12-24): FileIOCatalog merged a table transaction's
  expiry past a cherry-pick of the snapshot it removed, and the cleanup
  deleted the pick's data file. Reproduces through REST over
  `InMemoryCatalog`.
- **Fork:** fixed on `core-fixes` by 21ef82d, "Core: Clean up a
  transaction's expired files against the table it committed into": the
  transaction reads the table back once it commits, and its expiries
  clean up against that. On `core-perf`, c9ea71a does the same for
  catalog transactions, by table under its name now. Its tests are
  `TestTransactionExpiryCleanup` and
  `CatalogTransactionTests.anExpiryOfATableTheTransactionRenamesDeletesFilesOnceItCommits`.
  Published 2026-12-25 (`atomicio` dc7e1f2fce).
- **No workaround** to remove.
- **Canary:** `aTransactionsExpiryKeepsTheFilesOfASnapshotCherryPickedMeanwhile`;
  the soak's sample is
  `TestRebaseProperties#aTransactionsExpiryMergedPastACherryPickKeepsThePicksFiles`.

## Backports

Upstream fixes merged after 1.12.0 that the fork takes on `core-fixes`,
as cherry-picks of upstream's commits. They are not issues of this list:
upstream found and fixed them. A rebase onto a release that has one drops
it.

- **ADLSFileIO's listing names objects relative to their container**
  (apache/iceberg #18400, upstream `834441b960`, on `core-fixes` as
  `4b30f7ad41` since 2026-12-01). On 1.12.0, `listPrefix` returned each
  object's path in its container, not its `abfs[s]://` location. A list
  of the catalog's page store then named no page, so the page sweep
  (`deleteOrphanPages`) deleted nothing, and a caller that registered the
  newest metadata file it listed (`InlineCompatAssertions
  .runRegisterTableAfterDrop` in the ADLS suites) got a path it could not
  open. Tests: `testPageSweep` and `testRegisterTable` in the ADLS suites
  on a real account.

- **Flink's dynamic sink fails a job when another writer created its
  branch** (apache/iceberg #18419, upstream `067db056d0`, on `core-fixes`
  as `7064b85dd7` since 2026-12-01; its Flink 2.3 commit alone, the only
  Flink the fork builds, not upstream's backports to 2.2 and 1.20).
  On 1.12.0, two parallel writers of `DynamicIcebergSink` that both meet
  a table without its branch both create it (`TableUpdater
  .findOrCreateBranch`). The loser's table, loaded after the winner's
  commit, already holds the branch, so its `createBranch` fails at once
  with `IllegalArgumentException` ("Ref main already exists"), not with
  the `CommitFailedException` the method retries, and the job fails.
  Test: `DynamicSinkIT` (iceberg-fileio-flink-it), whose two generators
  create each table at once; it failed in the reference `JdbcCatalog`'s
  job.

- **Flink's Sink V2 aggregator leaves its table loader open**
  (apache/iceberg #18496, upstream `16bbd8c885`, on `core-fixes` as
  `8d0339e491` since 2026-12-02; Flink 2.3, the only Flink the fork
  builds). On 1.12.0, `IcebergWriteAggregator` opens a catalog-backed
  table loader and never closes it, one of the leaks C39 records; the
  fork takes upstream's commit for it and fixes the rest in C39's. Test:
  upstream's, in `TestIcebergCommitter`.

## Accepted Iceberg Behavior

The oracles accept these behaviors as Iceberg's semantics, not as
issues. A release that changes one of them breaks the oracle that
accepts it, so a rebase finds out anyway.

### A1. A replace transaction wins over concurrent changes, keeping their history

A replace replaces the table's data, schema and partitioning, whatever
changed since it began, without a conflict check: two racing replaces
with the same definition end as the second built it. That much is
Iceberg's intended semantics (rdblue, on PR #16289), and the fuzzers
accept it. Until 2026-10-20 they also accepted that the replace dropped
everything else other writers committed since it began, which C23 now
fixes: `TestCatalogFaultProperties` models a replace as the table when
it commits, with main's data and the schema replaced, and counts a
replace that can't be rebuilt, and fails, as a rejection.
`TestCatalogRaceProperties` still doesn't race replace transactions.

### A2. A create-or-replace that races a create fails

A create-or-replace transaction that finds no table, while another
writer creates one before it commits, fails with
`AlreadyExistsException`. It doesn't replace the new table.
`TestCatalogFaultProperties` counts that failure as a rejection. Until
C9's fix, it did so only when the create landed after the commit's
refresh of the table.

### A3. A handle to a re-created table can't commit

A commit through a handle to a table that was dropped and created again
under its name fails with `IllegalStateException` ("Table UUID does not
match"), not `CommitFailedException`. `TestCatalogRaceProperties`
(`REPLACED`) and `TestCatalogFaultProperties` accept that failure.

### A4. A delete file is checked against the version its commit lands on

Since 1.12.0 (#16146, "Core: Validate v2 deletes against concurrent
format upgrade"), a row delta checks each delete file against the format
version of the metadata its commit lands on, not the handle's. A handle
loaded while the table was v2 that adds a position delete file after
another writer upgraded the table to v3 fails with
`IllegalArgumentException` ("Must use DVs for position deletes in V3").
Before, the commit landed a v2 position delete in a v3 table.
`TestCatalogFaultProperties` counts that failure as a rejection.

### A5. A file from before a v3 upgrade gets its row ids once per lineage

A v3 commit gives row ids to every manifest it carries that has none,
as the manifests of a table's files from before its upgrade to v3 have
none. Each lineage does so on its own: on a branch from before the
upgrade, the same file gets ids that main's lineage didn't give it.
After main moves to such a branch (a replace that leaves main empty,
then a fast-forward to the branch; or a rollback to a snapshot from
before the upgrade), its next commit gives the file new ids, from the
table's next row id. The table's row ids stay disjoint, and stable along
each lineage. `TestCatalogFaultProperties` checks that a file's first
row id never changes along main's lineage (it keeps every snapshot's
parent, so the check holds across expiries); before round 7 of
2026-10-20 it checked across lineages and failed on this.

### A6. A transaction trims the metadata log under the bound it began with

Iceberg trims a table's metadata log to `write.metadata.previous-versions-max`
only when a build adds the previous metadata file to it
(`TableMetadata.Builder.addPreviousFile`), under that build's properties.
A transaction builds once per operation, and only its first build has a
previous file: a bound its later operations set takes effect at the next
commit. A catalog that applies a commit's updates in one build, a REST
server (`CatalogHandlers`) or the inline catalog's replay, trims under the
bound the commit sets. So after a transaction that lowers the bound, a
pointer table's log is longer than an inline table's, until the next
commit trims both. The log is history, not the table's state;
`TableScript`'s transactions leave the bound alone, so that
`TestInlineDifferentialProperties` compares the logs' lengths (round si1,
2026-10-30, found the difference when transactions set it).
