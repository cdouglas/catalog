# Iceberg core issues, one document each

Bugs in Apache Iceberg's core that fileio-catalog's fuzzers found, and,
from C15 on, a review of Iceberg's commit retry paths that their finds
prompted. Each
document covers the bug, a reproduction on Iceberg's own `InMemoryCatalog`,
the cause with links to the 1.12.0 source, and the fix. It also lists the
fix's tests, the workaround fileio-catalog dropped, its canary in
`TestIcebergCoreIssues` that asserts the bug is absent, and what to settle
before a pull request upstream. [../ICEBERG_ISSUES.md](../ICEBERG_ISSUES.md)
tracks their status for rebases.

The fixes are on branch
[`core-fixes`](https://github.com/cdouglas/iceberg/tree/core-fixes) of the
fork, one commit each on the `apache-iceberg-1.12.0` tag. As of 2026-10-18,
each cherry-picks onto upstream `main` (`9bbee07`); only C2's test file
conflicts, and only if C7 isn't picked first, and C8's, if C6 isn't. C9,
added 2026-10-19, cherry-picks onto `main` at `6890694bd` after C3; C10,
added the same day, onto `ddbd99073` on its own. C11, added 2026-10-20,
onto `3738f4a97` on its own, C12, the same day, after C10, and C13 after
C10 and C12; C14 after C6 and C8. C15 to C22, from the review, onto
`834441b96`: C16, C17, C19, C21 and C22 on their own, C15 after C10, C12
and C13, and C18 and C20 after C11; C23 after C3, C9 and C15. C24, added
2026-10-21, onto `834441b96` after C4, C11 and C20. C25, added
2026-10-24, onto `e70a2efcd` on its own. C26 and C27, added 2026-10-25,
were written on 1.12.0; their files are unchanged on `main` at
`97659351d4`. C28, added 2026-11-03, was written on 1.12.0, after C27;
its file is unchanged on `main` at `e70a2efcd0`. C29, added 2026-11-12,
was written on 1.12.0 after C27, whose lines in both `refresh` methods it
sits beside; on `main` at `e70a2efcd0`, which lacks C27, it needs C27
first or a one-line merge. C30, added 2026-11-17, was written on 1.12.0; the method it changes is
unchanged on `main` at `a6bc1f95e3`, and it applies there on its own.
C31, added 2026-11-18, was written on 1.12.0 (`core-fixes`); the method it
changes is unchanged on `main` at `a6bc1f95e3`. C32, added 2026-11-18, was
written on 1.12.0 (`core-fixes`); the method it changes is unchanged on
`main` at `a6bc1f95e3`. C33, added 2026-11-19, was written on 1.12.0 after
C28; its main change applies on `main` at `e70a2efcd0` on its own, and its
test file needs a one-line merge of imports without C28. C34, added the
same day, takes open PR #18760; its main change applies on `main` on its
own, and its tests use C28's and C33's test helpers. C35, added
2026-11-20, takes open PR #17986's `MergingSnapshotProducer` change; it
applies on `main` at `e70a2efcd0` on its own. C36, added the same day,
widens C2's check in `ManifestFilterManager` from the first row id to the
sequence numbers, and its second commit, added 2026-12-17, does the same in
`ManifestMergeManager`; on `main`, which lacks C2, each change is the
cache's check itself. C37, added 2026-12-02, is in Iceberg's Flink module (2.3, the
only one the fork builds); it applies on `main` at `e70a2efcd0` on its
own. C38, added the same day, was written on 1.12.0 (`core-fixes`); the
parsers and tasks it changes are unchanged on `main` at `e70a2efcd0`. C39,
added the same day, is in the Flink module (2.3) on 1.12.0 with #18496
cherry-picked before it; its document proposes splitting it into several
PRs. C40, added the same day, is in the Flink module's v1 sink (2.3); the
committer it changes is unchanged on `main` at `06f1574471`. C41, added
2026-12-03, was written on 1.12.0 (`core-fixes`); the method it changes is
unchanged there on `main` at `a6bc1f95e3`. C42, added 2026-12-07, was
written on 1.12.0 (`core-fixes`) after C2, whose `uncache` in both
manifest managers it edits, and C36; on `main` (`0cb5041b9c`), which lacks
them, it conflicts, and the same change takes the count updates out of
`cleanUncommitted` and `invalidateFilteredCache` instead. C43, added
2026-12-08, was written on 1.12.0 (`core-fixes`); on `main` at
`233fd163b3` its change merges on its own, but two of its tests conflict:
`TestFastAppend`'s sits after C11's (append commits removed-spec files)
tests and needs moving there, and
`main` runs `TestRemoveSnapshots`' tests as `@Test`, not `@TestTemplate`,
so its two there need porting. C44, added the same day, was written on
1.12.0 (`core-fixes`, after C43), and applies on `main` at `233fd163b3`
on its own. C45, added 2026-12-14, was written on 1.12.0 (`core-fixes`);
on `main` at `e70a2efcd0` its change merges on its own, and its
`TestJdbcCatalog` tests need a merge. C46, added 2026-12-16, was written
on 1.12.0 (`core-fixes`), and applies on `main` at `e70a2efcd0` on its
own.

| Issue | Fix | Before a PR |
|---|---|---|
| [C1. A delete that merges manifests gives existing rows new ids](C1.md) | upstream [#16263](https://github.com/apache/iceberg/pull/16263), in 1.11.0 | nothing to do |
| [C2. A retried commit gives a manifest a second row-id range](C2.md) | [`6c6b6fd`](https://github.com/cdouglas/iceberg/commit/6c6b6fd787d1a57ddfc789ce2ec7d0dc32a88582) | four caches: one PR or four |
| [C3. A replace transaction brings back a snapshot expired since it began](C3.md) | [`56527cb`](https://github.com/cdouglas/iceberg/commit/56527cb60aa7ca54d77cb0795d9a821b56800f7b) | already reported as #13651: add to it; coordinate with PR #16943 |
| [C4. A stale handle fails on a manifest in a newer partition spec](C4.md) | [`bfc20da`](https://github.com/cdouglas/iceberg/commit/bfc20da320f4b40715e17571dab16053637f33d4) | ready |
| [C5. Rewriting manifests fails on a table without a current snapshot](C5.md) | [`f723a52`](https://github.com/cdouglas/iceberg/commit/f723a52a663326cf5fd80d763df1a2d4988dc1f7) | don't file: PR #16645 makes the change; offer the concurrent-replace test |
| [C6. A repeated cherry-pick leaves a table it can't plan](C6.md) | [`724608a`](https://github.com/cdouglas/iceberg/commit/724608a099eec717e59b11cd09cb062a4dfceb28) | least certain: cost and semantics |
| [C7. The all_* metadata tables miss the row ids of an upgraded file](C7.md) | [`2779515`](https://github.com/cdouglas/iceberg/commit/27795151cf7ec998a6ee018e31f6cbe85b021cd1) | ready |
| [C8. A deletion vector older than its data file leaves a table Iceberg can't plan](C8.md) | [`1d46241`](https://github.com/cdouglas/iceberg/commit/1d46241c7cb1693801b1f6b2dc5300e233e5495e) | propose the commit check alone: maintainers oppose the skip in planning |
| [C9. A create-or-replace replaces a table created since it began with a different one](C9.md) | [`b7a2abd`](https://github.com/cdouglas/iceberg/commit/b7a2abd8ff75f5f00681c5ac4e24f0b0d99b3a36) | coordinate with PR #16943, which turns the race into a replace; frame it apart from #16289, which rdblue -1'd |
| [C10. An expiry that retries after a conflict fails on what its first attempt removed](C10.md) | [`8900018`](https://github.com/cdouglas/iceberg/commit/8900018d2405b5343eb676a8953da40df21a4112) | ready; optionally also guard the builder's list size |
| [C11. An append commits files of a partition spec another writer removed](C11.md) | [`69e83ef`](https://github.com/cdouglas/iceberg/commit/69e83effcbc7c59ec1c2822c6af38605d445501f) | the REST window needs a requirement or a server-side check |
| [C12. An expiry follows the GC and retention settings its table had when it was created](C12.md) | [`0824e0d`](https://github.com/cdouglas/iceberg/commit/0824e0d62d00c16e4015b5ba61044b599f4f7b79) | coordinate with PR #17791 (`gc.enabled`); settle whether `now` should be per attempt |
| [C13. An expiry that committed reports a failure when its file cleanup fails](C13.md) | [`7f3708a`](https://github.com/cdouglas/iceberg/commit/7f3708a2219a897bf5f5df81a39e845ea72c9580), [`078b3c69b4`](https://github.com/cdouglas/iceberg/commit/078b3c69b4) | ready; the incremental-cleanup checks have the same flaw |
| [C14. A cherry-pick of a snapshot expired since it was picked fails with a NullPointerException](C14.md) | [`b1f2e01`](https://github.com/cdouglas/iceberg/commit/b1f2e01e4d761d2725adbcd3a8896b6f7ada07ab) | ready |
| [C15. An expiry in a transaction deletes files before the transaction commits](C15.md) | [`44fce44`](https://github.com/cdouglas/iceberg/commit/44fce44fa44468738dd6a56316307aedcf764453) | ready; cite the #13631 regression |
| [C16. A rollback undoes another writer's rollback, or fails with an NPE when its target expires](C16.md) | [`14d869e`](https://github.com/cdouglas/iceberg/commit/14d869e9d4d0c135c736f775d26dbea9ce49f735) | ready |
| [C17. Location and partition statistics updates fail after one concurrent commit](C17.md) | [`b0669b6`](https://github.com/cdouglas/iceberg/commit/b0669b67740742fdf9c56511d80ccb46557731ff) | coordinate with PR #18204 (partition statistics) |
| [C18. A replace of partitions, an overwrite checking its filter, or a merge of appended manifests fails with an NPE on a removed spec](C18.md) | [`4692c71`](https://github.com/cdouglas/iceberg/commit/4692c719a5a8d796fa99b62518839ea63ba58360) | fold into C11's PR |
| [C19. A sort order replaced after another writer renamed its column fails with an NPE](C19.md) | [`7e4517f`](https://github.com/cdouglas/iceberg/commit/7e4517f5d6acdccfcb2c60ae070e56d09ffba9a5) | ready; succeed (as REST does) or fail |
| [C20. A row delta whose starting snapshot expired fails with IllegalArgumentException](C20.md) | [`b967a0a`](https://github.com/cdouglas/iceberg/commit/b967a0a857788117019d5dba37e4b2faddfda0b2) | ready |
| [C21. Ref and spec removals applied to newer metadata lose a concurrent commit or remove a spec in use](C21.md) | [`517c1c4`](https://github.com/cdouglas/iceberg/commit/517c1c4a882f0b9613093947d5ed2bb92c35bac1) | more expiry conflicts with main; new branches still a gap |
| [C22. A snapshot removal applied to newer metadata drops a ref set since](C22.md) | [`a2a7847`](https://github.com/cdouglas/iceberg/commit/a2a78474660be2204654565b40d2874344b8a7e5) | already reported (#6710, dev@ 2026-02): answer the dev@ thread's objection; check other clients' `remove-snapshots` |
| [C23. A replace transaction drops what other writers committed since it began](C23.md) | [`29566e9`](https://github.com/cdouglas/iceberg/commit/29566e98f465165b647d310c30c70af4ee613ba0) | coordinate with PR #16943: propose failing where it falls back |
| [C24. A commit that removes a data file keeps its deletion vector](C24.md) | [`7f88e98`](https://github.com/cdouglas/iceberg/commit/7f88e9888e8686da101fe88c4c1fb4e5d8dd9860) | review PR #18197: propose its first commit; its second reverses #11131; offer the retry test |
| [C25. A rewrite with an older data sequence number drops a delete it still needs](C25.md) | [`0e0e9bb`](https://github.com/cdouglas/iceberg/commit/0e0e9bb2794fb6a7233e5c03158dd6c42320934f) | review PR #10962: propose its age-off half alone; settle with C24's eager cleanup |
| [C26. A row delta whose conflict filter misses a file commits a second deletion vector for it](C26.md) | [`04a2388`](https://github.com/cdouglas/iceberg/commit/04a2388943f6a7186b75808519e2a4c000af6eaa) | revive PR #15966 with the partition-scoped check, which keeps #15653's pruning; cite #17206 |
| [C27. A handle to a dropped table fails with an NPE once it has reported the drop](C27.md) | [`628063f`](https://github.com/cdouglas/iceberg/commit/628063f534100322f00dea99f6e78ac530b77ae5) | ready; cite #1513 and #1553, which this completes; run the Hive and Glue tests |
| [C28. A JDBC commit whose UPDATE committed but whose reply was lost is reported as failed](C28.md) | `d69176a` | don't file: #18743 reports it and PR #18745 fixes the zero-row UPDATE; offer the other cases and tests there |
| [C29. A load racing a drop with purge reports a missing metadata file](C29.md) | [`207fce3`](https://github.com/cdouglas/iceberg/commit/207fce372c220471a6950a688fc21a40701dc595) | ready; frame it by `CatalogTests.testLoadTableWithMissingMetadataFile` (a file still named is lost) and #5510 (drops tolerate a lost file); run the Hive and Glue tests |
| [C30. A removal of more snapshots than a table has fails with IllegalArgumentException](C30.md) | [`e1853ce`](https://github.com/cdouglas/iceberg/commit/e1853cec0b601e887340ad6b681a055e4dad212d) | ready; one line: settle with reviewers that a removal of snapshots already gone is a no-op, not a conflict; #13647's thread expects bulk updates back, which makes it reachable from Java's client |
| [C31. An expiry cleans up the files of snapshots another writer removed](C31.md) | [`67a523a`](https://github.com/cdouglas/iceberg/commit/67a523ae14) | not reported: open an issue with the reproduction, leading with the window after the commit (any catalog); Spark's action is a second change |
| [C32. A partitions-table row depends on the order its manifests are read](C32.md) | [`c82e05c`](https://github.com/cdouglas/iceberg/commit/c82e05cd72a0f7b822cd43fdd5542620b2ff995e) | ready: a PR with the test; settle which spec a tie reports (the greatest id here); cite #4516's review |
| [C33. A JDBC namespace property set fails when another writer sets or removes one of its keys](C33.md) | [`d4cc466`](https://github.com/cdouglas/iceberg/commit/d4cc46604d) | ready: a PR with the tests, citing #4220's review; settle the retry bound |
| [C34. A JDBC namespace create that loses to a concurrent create fails with UncheckedSQLException](C34.md) | [`584bcfd`](https://github.com/cdouglas/iceberg/commit/584bcfd97b) | don't file: #18759 reports it and PR #18760 fixes it (approved); offer the narrowing to a key violation, with the lost-reply test |
| [C35. A transaction retried after a conflict counts its delete files twice in the snapshot summary](C35.md) | [`25bebf2`](https://github.com/cdouglas/iceberg/commit/25bebf2c0b) | don't file alone: offer the transaction's path as a test on PR #17986, which carries the fix |
| [C36. A transaction retried after a conflict lists an earlier update's manifest with its first attempt's sequence numbers](C36.md) | [`1c38c22`](https://github.com/cdouglas/iceberg/commit/1c38c22dc6), [`e492ea5`](https://github.com/cdouglas/iceberg/commit/e492ea5ce6) | don't file: #19186 reports it and PR #19187 fixes it; offer #19187 the merge's test its final tests lack, and the two scan tests (C36.md "Before a PR") |
| [C37. Flink's orphan-file job warns of each snapshot without a manifest list](C37.md) | [`31a0a67`](https://github.com/cdouglas/iceberg/commit/31a0a67c61) | ready: a PR with the test, on the newest Flink module |
| [C38. A metadata-table task rebuilt from JSON leaves the FileIO it loads open](C38.md) | [`867bb74`](https://github.com/cdouglas/iceberg/commit/867bb7422f), [`47c9fb2`](https://github.com/cdouglas/iceberg/commit/47c9fb2b3c) | settle loading for each read or a shared cache with upstream (C38.md "Fix"), then a PR with its core test (the two commits as one) |
| [C39. Flink's operators leave the catalogs they load open](C39.md) | [`e6411ed`](https://github.com/cdouglas/iceberg/commit/e6411edb5f) | split by operator family, one form of close for all (C39.md "Before a PR"); port to 1.20, 2.1 and 2.2 |
| [C40. Flink's sink loses a writer's last rows when a checkpoint comes between its writers' ends](C40.md) | [`0372749`](https://github.com/cdouglas/iceberg/commit/0372749c77) | ready: a PR with the tests, on the newest Flink module and ported to the others; reference #15846 and #15913 (C40.md "Before a PR") |
| [C41. A merging commit takes a manifest without live files for data, and keeps delete files no row needs](C41.md) | [`bc5f8aa`](https://github.com/cdouglas/iceberg/commit/bc5f8aaa45) | ready: frame it as consistency with the list the commit keeps (C41.md "Before a PR"); compose with C25's PR #10962 |
| [C42. A commit retried after a conflict counts the manifests an earlier attempt replaced](C42.md) | [`72c5271`](https://github.com/cdouglas/iceberg/commit/72c5271fbb) | don't file alone: offer PR #19187, which carries the same count, the reproductions without a transaction and the filter manager's case (C42.md "Before a PR") |
| [C43. A new schema or partition spec takes the id of one an expiry removed](C43.md) | [`69ecc4a`](https://github.com/cdouglas/iceberg/commit/69ecc4a045) | a spec change (`last-schema-id`, `last-spec-id`): discuss on dev@ first and expect a vote; it revisits #2096's answer on schema ids; update the REST OpenAPI schema, and comment on #18677 and #19389 (C43.md "Before a PR") |
| [C44. A new view version takes the id of one the view's expiry dropped](C44.md) | [`22183ce`](https://github.com/cdouglas/iceberg/commit/22183ce66a) | a spec change (`last-version-id`), proposed with C43's; present the REST revert with the materialized view specs' freshness by id, revisit #8147's view requirements, and comment on #11041, #9830 and #19370 (C44.md "Before a PR") |
| [C45. A commit racing a drop with purge reports a missing manifest list](C45.md) | [`e2996b2`](https://github.com/cdouglas/iceberg/commit/e2996b22b9) | frame it as C29's sibling, the same race one read later; run the Hive and Glue suites; a reviewer may prefer a retry on the next attempt (C45.md "Before a PR") |
| [C46. A replace keeps the properties of columns its new schema lacks](C46.md) | [`0a2a163`](https://github.com/cdouglas/iceberg/commit/0a2a163000) | two halves, which can go as two PRs: dropping the dropped columns' keys (a schema update's rule, and #17954's), and validating the replacement (a create's rule), which changes what a replace accepts (C46.md "Before a PR") |
