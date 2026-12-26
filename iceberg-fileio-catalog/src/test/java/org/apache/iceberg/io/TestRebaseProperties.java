/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.io;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.statistics.Statistics;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.InMemoryAtomicFileIO.Fault;

/**
 * The oracle of the conflict encodings: a commit that the catalog admits on a table changed since
 * its writer read it must be what Iceberg's own retry of the operation would commit there.
 *
 * <p>A generated schedule ({@link TableScript}) builds a table, then an operation R runs on it.
 * Just before R's first write to the catalog, a window of one to three other commands commits
 * through another catalog instance on the same storage, so R's record lands on a table that may
 * have changed since R read it. The same run happens twice, on separate storage: once in the
 * subject, a catalog under the encoding being tested, and once in the reference, a catalog that
 * conflicts on the table's whole version, where a changed table fails R's record and Iceberg
 * retries R on a fresh read (refresh, apply, validate, commit).
 *
 * <p>Then:
 *
 * <ul>
 *   <li>a record the subject admitted on a changed table (R committed without a conflict) must be
 *       one the reference's retry committed, and the two tables must be logically equal ({@link
 *       TableViews#logical}): no false negative;
 *   <li>otherwise both runs are Iceberg's retries, and must end alike.
 * </ul>
 *
 * <p>An expiry is the exception: the subject's merge of one onto a changed table removes the
 * snapshots it chose on the table it read, where Iceberg's retry chooses again on the table the
 * window left (a retained count counts the window's snapshots too). Its reference runs the window,
 * then removes exactly the snapshots R removes after the prefix alone (matched by sequence number),
 * as Iceberg's builder does: a merge that removes a snapshot a ref names, which the builder
 * refuses, fails it ({@link #aMergedExpiryRemovesWhatItChoseOnItsBase}).
 *
 * <p>The subject draws its encoding, and whether R's writer pins what Iceberg commits once (a
 * schema or spec update, a ref reset): replay must tell that from the delta too ({@link
 * TableChange#commitOnce}), as it must for a writer that does not pin. Where R's schema or spec
 * updates cancelled, its delta shows none, so replay merges what R changed, and Iceberg's retry,
 * which refuses them, commits nothing to compare with: that admission stands ({@link
 * #cancelledCommitOnce}). Half the tries merge manifests (C2 (retry oracle never merges
 * manifests)): the table's {@code commit.manifest.min-count-to-merge} is 2, so a merging producer
 * (a merge append, an overwrite, a delete, a row delta) rewrites its branch's manifests into one
 * with its own, and data commands add one to three files, so a commit that removes one rewrites a
 * manifest that keeps the others: a manifest R wrote then keeps older entries, whose sequence
 * numbers and row ids the merge must leave as they were ({@link TableViews#logical}'s manifests).
 * The statistics count, per encoding, the conflicts a retry repaired (false positives), those a
 * retry confirmed, and the admitted records. Under the Lamport clock the subject is a reference
 * too, which sets the baseline.
 *
 * <p>In half the tries, each property but the reads oracle runs its subject without snapshot
 * paging beside a twin paged at a drawn block and window (SNAPSHOT_PAGING.md, "Testing"): the
 * twin must end as its own reference does, and admit R's record as the subject does, but where
 * it needs a snapshot the window sealed ({@link #admission}). It found Bug 129 (sealed rejections
 * misattributed).
 *
 * <p>{@link #aMergedAppendIsWhatItsRetryWouldCommit} probes the merge ({@link Landing}) on its own:
 * its subject admits every delta that can be finalized where it lands ({@link
 * AdmitDeltasEncoding}), and R is an append that validates nothing, whose retry commits on any
 * table; {@link #aMergedAppendAfterAnUpgradeIsWhatItsRetryWouldCommit} does so on tables upgraded
 * to v3. The other properties aim at what each encoding reads: blind-append's appends, the
 * validated commits partition-vector and manifest-window judge by their checks (also racing the
 * removal of the files they read, delete files their retries drop, and writers that store the
 * table otherwise than R's writer: C1 (list-file snapshots stamp nothing)), deletes by name of
 * files R's table lacks, which the window appends ({@link
 * #aDeleteOfAFileItsTableLacksIsWhatItsRetryWouldCommit}: Bug 175 (delete of unseen file merged),
 * which the fault fuzzer found), and the guards all of them read whatever a record checks.
 *
 * <p>R may be a step of several commands (the review's C3, gap plan 2.6): a table transaction,
 * whose record adds a snapshot per data commit in it, and whose reference is Iceberg's {@code
 * BaseTransaction} retry, committing each of its updates again on the table as it is ({@link
 * #anAdmittedTransactionIsWhatItsRetryWouldCommit}). And the window may hold a record that itself
 * landed on a table changed since its writer read it: an inner racer, through a catalog of its
 * own, commits just before the window's last step writes, so that step merges (or conflicts and
 * is retried), and R is judged after it ({@link
 * #aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit}).
 *
 * <p>{@link #anAdmittedReadSeesTheRowsItRead} is the oracle of serializable reads
 * (docs/CATALOG_TRANSACTIONS.md, "No false negatives"): R is a serializable catalog transaction
 * that scans a ref of the table under a row filter and writes another table, the same one, or
 * nothing, and the window commits on the table before R's commit reads the catalog, just before
 * its record is written, or both. Its oracle needs no reference: if the catalog admits R, the
 * rows of the ref under the filter where R took effect ({@link TableViews#rows}: tokens that a
 * rewrite keeps, each with the delete files that delete from it, and the schema the scan reads
 * them with) must be the rows R's scan read, with the schema it read them with.
 * It judges a catalog that judges reads by their filters as it does one that judges them by their
 * refs; the statistics count, per encoding and table storage, the reads rejected whose rows had
 * not changed (false positives), with their reasons.
 *
 * <p>{@link #anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable} is the oracle of a
 * catalog transaction's writes (errata D12): R is a catalog transaction over two tables, windows
 * commit to both, and its reference commits R's members table by table, staged on the same read,
 * as Iceberg's table transactions, whose retries apply them again on the tables as they are. A
 * record admitted must leave both tables as the reference does; one rejected, both as the windows
 * left them.
 *
 * <p>Each was calibrated against mutants of what it guards (fuzz/mutants; the reads oracle,
 * fuzz/mutants/reads.sh).
 */
class TestRebaseProperties {

  private static final String WAREHOUSE = "mem:///warehouse";
  private static final String CATALOG = WAREHOUSE + "/catalog-c";
  // No backoff between Iceberg's retries, which every raced commit of the reference makes. And
  // every commit's first attempt refreshes, as Iceberg's do (fileio.catalog.commit.refresh
  // always, where the test JVM sets never): the window's commits and its racers must commit as
  // Iceberg commits once, on a fresh read, for their snapshots to compare exactly (row ids
  // included) with the reference's; staged on what their handles hold (the inner racer's, the
  // prefix's table), replay would merge them, which gives their new rows other ids, as it may a
  // merged R's. R lands after the window whatever its first attempt stages on: the window lands
  // just before its first write.
  private static final Map<String, String> PROPERTIES = Map.of(
      CatalogProperties.TABLE_DEFAULT_PREFIX + TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0",
      LogCatalogProperties.COMMIT_REFRESH, "always");

  /**
   * The names the window's first writer gives its first files ({@link Run#racers}: "w"), which R's
   * deletes by name may name besides the table's files ({@link TableScript.Kind#DELETE_BY_NAME}):
   * files R's table lacks until the window appends them.
   */
  static final List<String> WINDOW_NAMES = List.of(
      "mem:///data/w/f0.parquet", "mem:///data/w/f1.parquet", "mem:///data/w/f2.parquet");

  /** The names of the files the window of a catalog transaction's second table adds, as above. */
  static final List<String> OTHER_WINDOW_NAMES = List.of(
      "mem:///data/wo/f0.parquet", "mem:///data/wo/f1.parquet", "mem:///data/wo/f2.parquet");

  /** R's writer's form of property changes ({@code propertyMerge}: by key) is drawn. */
  @Property(tries = 300)
  void anAdmittedCommitIsWhatItsRetryWouldCommit(
      @ForAll("encodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("modes") LocalCatalogMode mode,
      @ForAll boolean pinned,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("windows") List<TableScript.Cmd> window,
      @ForAll("operations") TableScript.Cmd r,
      @ForAll boolean merging,
      @ForAll("twins") int twin,
      @ForAll boolean propertyMerge) {
    withPropertyMerge(propertyMerge, () -> check(twin, encoding, formatVersion, partitioned, mode,
        pinned, merging, List.of(), prefix, window, r));
  }

  @Property(tries = 300)
  void aMergedAppendIsWhatItsRetryWouldCommit(
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("prefixesOrNone") List<TableScript.Cmd> prefix,
      @ForAll("windows") List<TableScript.Cmd> window,
      @ForAll("appends") TableScript.Cmd r,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, AdmitDeltasEncoding.register(), formatVersion, partitioned, mode, true, merging,
        List.of(), prefix, window, r);
  }

  /**
   * The merge on a table upgraded to v3: a v2 table's data and branches, its upgrade, then
   * appends racing appends. A v3 commit gives row ids to the data manifests it keeps that have
   * none (written before the upgrade), so a record carries ids for manifests it did not write,
   * which the merge must move with its own, or refuse where the table's lists hold the manifest
   * with others (design.md I3a).
   */
  @Property(tries = 300)
  void aMergedAppendAfterAnUpgradeIsWhatItsRetryWouldCommit(
      @ForAll boolean partitioned,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("upgrades") List<TableScript.Cmd> prefix,
      @ForAll("upgradeWindows") List<TableScript.Cmd> window,
      @ForAll("appends") TableScript.Cmd r,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, AdmitDeltasEncoding.register(), 2, partitioned, mode, true, merging, List.of(),
        prefix, window, r);
  }

  /**
   * Blind-append's own case: appends, and appends that validate (an exactly-once sink's checkpoint
   * append, an insert-only row delta), racing appends on inline-ML tables, and a time in four two
   * appends and an expiry ({@link #expiredHistories}), which may remove R's parent, a snapshot
   * added since R's base, or only older snapshots.
   */
  @Property(tries = 300)
  void aBlindAppendIsWhatItsRetryWouldCommit(
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("appendWindows") List<TableScript.Cmd> window,
      @ForAll("appendLike") TableScript.Cmd r,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, BlindAppendEncoding.NAME, formatVersion, partitioned, mode, true, merging,
        List.of(), prefix, window, r);
  }

  /**
   * Partition-vector's and manifest-window's case: operations whose producers say what their
   * retries check (overwrites, row deltas, deletes, rewrites, dynamic overwrites, and appends),
   * racing data commits, half of them in the same partitions, on inline-ML tables. The window's
   * writer has R's mode half the time, else one drawn apart from it (pointer, inline TM or inline
   * ML), and a quarter of the time the window is C1's race ({@link #listFileRaces}): a writer that
   * does not inline manifest lists commits in R's partition, then one that does appends elsewhere.
   */
  @Property(tries = 300)
  void aValidatedCommitIsWhatItsRetryWouldCommit(
      @ForAll("validatedEncodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("validatedRaces") Race race,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, encoding, formatVersion, partitioned, mode, true, merging, race.writers(), prefix,
        race.window(), race.r());
  }

  /**
   * What the merging encodings read whatever a record checks (their guards), and what an opaque
   * producer's retry checks: a blind, validated or opaque commit racing its branch's reset (a
   * rollback, a fast-forward), snapshots removed (an expiry, past which a retry that validates
   * from an expired snapshot cannot see), the table or its specs changed, or a checkpoint
   * committed, and data commits, on inline-ML tables. Concern-vector reads the removal too.
   */
  @Property(tries = 300)
  void aCommitRacingItsGuardsIsWhatItsRetryWouldCommit(
      @ForAll("guardedEncodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("guardPrefixes") List<TableScript.Cmd> prefix,
      @ForAll("guardWindows") List<TableScript.Cmd> window,
      @ForAll("guarded") TableScript.Cmd r,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, encoding, formatVersion, partitioned, mode, true, merging, List.of(), prefix,
        window, r);
  }

  /**
   * What the removal of snapshots guards for a validated commit: its retry validates the history
   * from a snapshot to its branch's head, which an expiry can cut while a ref keeps R's parent (and
   * its list, which the merge builds on). A branch at main's head; then commits to main and an
   * expiry race a commit that validates from main's head or, a position delete on a v3 table (its
   * deletion vectors), from the table's first snapshot: half the time an expiry of all but each
   * branch's head, which removes the first commit (a snapshot added since R's base, between its
   * parent and main's head: Iceberg's retry fails), half the time one that keeps the last three of
   * each branch, R's parent and the two commits among them, and removes only older snapshots (a
   * retry that validates from the table's first snapshot fails; one from R's parent commits). R's
   * record does not say where its retry validates from, so it conflicts in either.
   */
  @Property(tries = 300)
  void aValidatedCommitWhoseHistoryExpiredIsWhatItsRetryWouldCommit(
      @ForAll("validatedEncodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("keptHeads") List<TableScript.Cmd> prefix,
      @ForAll("expiredHistories") List<TableScript.Cmd> window,
      @ForAll("validatingHistory") TableScript.Cmd r,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, encoding, formatVersion, true, mode, true, merging, List.of(), prefix, window, r);
  }

  /**
   * An expiry R racing a window of data commits (to main or a branch), resets (rollbacks,
   * fast-forwards, cherry-picks), refs created on snapshots the table has or removed, other
   * expiries, or any single command, on a table with branches and staged snapshots. An encoding
   * that merges an expiry onto a changed table must do so only where no ref came to name a snapshot
   * it chose, and leave the table as the window, then the removal of exactly those snapshots, would
   * ({@link #verify}'s expiry reference); one it rejects, Iceberg's retry commits.
   */
  @Property(tries = 300)
  void aMergedExpiryRemovesWhatItChoseOnItsBase(
      @ForAll("encodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineModes") LocalCatalogMode mode,
      @ForAll boolean pinned,
      @ForAll("guardPrefixes") List<TableScript.Cmd> prefix,
      @ForAll("expiryWindows") List<TableScript.Cmd> window,
      @ForAll("expiries") TableScript.Cmd r,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, encoding, formatVersion, partitioned, mode, pinned, merging, List.of(), prefix,
        window, r);
  }

  /**
   * The catalog module suite's shrunk sample after Bug 205's fix (seed 2211963002949764031): a
   * prefix transaction whose position delete does not apply sets a snapshot's statistics file and
   * removes it. Its delta was the removal alone, which replay applies as nothing, so the version
   * it landed as was its base, where the writer adopted the new version Iceberg commits for it
   * (the replay check). A commit of its own writes alone goes whole.
   */
  @Example
  void aTransactionThatOnlySetAndRemovedAStatisticsFileGoesWhole() {
    aMergedExpiryRemovesWhatItChoseOnItsBase("lamport", 2, true, LocalCatalogMode.APPEND_TM, true,
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.TRANSACTION, 2, 3, 3),
            cmd(TableScript.Kind.POSITION_DELETE, 3, 6, 3),
            cmd(TableScript.Kind.STATISTICS, 8, 3, 1),
            cmd(TableScript.Kind.STATISTICS, 10, 0, 9)),
        List.of(cmd(TableScript.Kind.LONG_OVERWRITE, 9, 8, 0),
            cmd(TableScript.Kind.INSERT_ROW_DELTA, 7, 5, 0),
            cmd(TableScript.Kind.FAST_FORWARD, 1, 7, 8)),
        cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 9, 1, 5), true, 0);
  }

  /**
   * Soak main15c-s-3's rebase.9 (seed -7762301459713573689, try 6): a table holding one path
   * twice. A staged append is picked onto main; a replace empties main's history, so the staged
   * snapshot is picked again, and then the first pick itself, whose source Iceberg's duplicate
   * check does not follow back to the staged snapshot: main has the staged files twice, each entry
   * with its own row ids, which every later snapshot keeps. The row-id invariant matched a
   * snapshot's files to its parent's by path, so the two entries' ids read as changed; it matches
   * them by entry, a path and the sequence number of the commit that added it.
   */
  @Example
  void aTablePickedTwiceHoldsAPathTwiceEachEntryWithItsRowIds() {
    aMergedExpiryRemovesWhatItChoseOnItsBase("manifest-window", 3, false,
        LocalCatalogMode.COMPACT_TM, true,
        List.of(cmd(TableScript.Kind.STAGED_APPEND, 11, 4, 5),
            cmd(TableScript.Kind.OVERWRITE_PARTITION, 6, 9, 2),
            cmd(TableScript.Kind.CHERRY_PICK, 11, 6, 4),
            cmd(TableScript.Kind.MERGE_ROW_DELTA, 3, 4, 4),
            cmd(TableScript.Kind.REPLACE, 5, 7, 0),
            cmd(TableScript.Kind.RENAME_COLUMN, 8, 10, 6),
            cmd(TableScript.Kind.CHERRY_PICK, 8, 0, 1),
            cmd(TableScript.Kind.SORT_ORDER, 2, 7, 1),
            cmd(TableScript.Kind.INSERT_ROW_DELTA, 9, 2, 8),
            cmd(TableScript.Kind.FAST_FORWARD, 3, 11, 8),
            cmd(TableScript.Kind.CHERRY_PICK, 7, 6, 11),
            cmd(TableScript.Kind.SET_PROPERTY, 0, 4, 1),
            cmd(TableScript.Kind.STAGED_APPEND, 0, 7, 6),
            cmd(TableScript.Kind.FAST_APPEND, 5, 7, 7)),
        List.of(cmd(TableScript.Kind.FAST_APPEND, 6, 11, 5),
            cmd(TableScript.Kind.CREATE_BRANCH, 10, 1, 7),
            cmd(TableScript.Kind.CREATE_BRANCH, 10, 9, 7)),
        cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 8, 8, 5), true, 2);
  }

  /**
   * What a validated commit's checks read of the files commits since removed, and what its retry
   * drops: data in one partition; then commits that remove its files (an overwrite, a delete) or
   * add delete files in another partition (an equality delete, alone or with a whole file's
   * removal) and move the table on race a commit on that partition that validates its files exist
   * (a row delta, a rewrite) or removes them all (the partition's delete, overwrite or
   * replacement). A merging retry drops the delete files older than every data file it keeps.
   */
  @Property(tries = 300)
  void aValidatedCommitRacingRemovalsIsWhatItsRetryWouldCommit(
      @ForAll("validatedEncodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("removals") List<List<TableScript.Cmd>> sample,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, encoding, formatVersion, true, mode, true, merging, List.of(), sample.get(0),
        sample.get(1), sample.get(2).get(0));
  }

  /**
   * Bug 175 (delete of unseen file merged): R deletes files by name ({@link
   * TableScript.Kind#DELETE_BY_NAME}: by path, by data file, through an overwrite or a row delta),
   * among them a name the window's first writer gives a file it appends ({@link #WINDOW_NAMES}),
   * which R's table lacks, and half the time a file R's table holds too. Iceberg's delete deletes
   * nothing for a name its table lacks, and its retry, on the table the window left, deletes the
   * file. The window: an append (to main, or to a branch, which R's delete of main's files does not
   * reach) in the partition of the data file R names, then up to two data commits or single
   * commands.
   */
  @Property(tries = 300)
  void aDeleteOfAFileItsTableLacksIsWhatItsRetryWouldCommit(
      @ForAll("guardedEncodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("prefixesOrNone") List<TableScript.Cmd> prefix,
      @ForAll("unseenDeletes") Race race,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, encoding, formatVersion, partitioned, mode, true, merging, race.writers(), prefix,
        race.window(), race.r());
    TableScript.Cmd append = race.window().get(0);
    int written = merging ? append.a % 3 + 1 : 1;
    int named = race.r().b / 3 % WINDOW_NAMES.size();
    Statistics.label("the name R's table lacks")
        .collect((named >= written ? "a file no writer adds"
            : append.kind == TableScript.Kind.BRANCH_APPEND ? "a file the window appends to a branch"
                : "a file the window appends to main")
            + (race.r().b % 3 == 2 ? ", with a file R's table holds" : ", alone"));
  }

  /**
   * R a delete by name of a name the window's first writer gives its first files, alone or with a
   * live file ({@code b % 3} 1 or 2), and the window it races: an append in the partition R's data
   * file for that name has ({@code c}), then up to two data commits or single commands.
   */
  @Provide
  Arbitrary<Race> unseenDeletes() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<TableScript.Kind> appends = Arbitraries.frequency(
        Tuple.of(2, TableScript.Kind.FAST_APPEND), Tuple.of(2, TableScript.Kind.MERGE_APPEND),
        Tuple.of(1, TableScript.Kind.BRANCH_APPEND));
    Arbitrary<Integer> names = Arbitraries.of(1, 2, 4, 5, 7, 8, 10, 11);
    Arbitrary<List<TableScript.Cmd>> rest = Arbitraries.oneOf(
            TableScript.commands(VALIDATED::contains),
            TableScript.windowCommands(TestRebaseProperties::single))
        .withoutEdgeCases()
        .list().ofMaxSize(2);
    return Combinators.combine(appends, small, small, rest, small, names, small)
        .as((kind, a, b, after, ra, rb, c) -> {
          List<TableScript.Cmd> window = new ArrayList<>();
          window.add(new TableScript.Cmd(kind, a, b, c));
          window.addAll(after);
          return new Race(window, List.of(),
              new TableScript.Cmd(TableScript.Kind.DELETE_BY_NAME, ra, rb, c));
        })
        .withoutEdgeCases();
  }

  /**
   * C3's retry half (gap plan 2.6): R a table transaction of two to four commands, mostly data
   * commits, each adding a snapshot, so its record adds several, racing data commits or any single
   * command on an inline table. Iceberg's {@code BaseTransaction} retries a conflict by committing
   * each of its updates again on the table as it is (a producer validating again, an update made
   * on the stale table failing), the reference; a record the subject admits on a changed table
   * must be what that retry commits.
   */
  @Property(tries = 300)
  void anAdmittedTransactionIsWhatItsRetryWouldCommit(
      @ForAll("encodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineModes") LocalCatalogMode mode,
      @ForAll boolean pinned,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("dataWindows") List<TableScript.Cmd> window,
      @ForAll("transactions") List<TableScript.Cmd> r,
      @ForAll boolean merging,
      @ForAll("twins") int twin,
      @ForAll boolean propertyMerge) {
    withPropertyMerge(propertyMerge, () -> check(twin, encoding, formatVersion, partitioned, mode,
        pinned, merging, List.of(), prefix, window, r));
  }

  /**
   * Round main7im-s-2's rebase.10, as printed (Bug 205): R, a table transaction, sets a snapshot's
   * statistics file, appends, and removes the file again; the window sets that snapshot's file.
   * R's delta carried neither its set nor its removal, so its append merged over the window's file,
   * which stayed, where Iceberg's retry applies R's updates again and ends with none.
   */
  @Example
  void aTransactionThatSetAndRemovedAStatisticsFileRemovesTheWindows() {
    anAdmittedTransactionIsWhatItsRetryWouldCommit("concern-vector", 3, true,
        LocalCatalogMode.APPEND_TM, true,
        List.of(cmd(TableScript.Kind.DELETE_FILE, 3, 4, 2),
            cmd(TableScript.Kind.DELETE_BY_NAME, 4, 9, 6),
            cmd(TableScript.Kind.REPLACE, 9, 8, 1),
            cmd(TableScript.Kind.ADD_PARTITION_FIELD, 5, 3, 4),
            cmd(TableScript.Kind.REMOVE_REF, 4, 10, 7),
            cmd(TableScript.Kind.REMOVE_REF, 10, 5, 4),
            cmd(TableScript.Kind.BRANCH_APPEND, 6, 0, 11),
            cmd(TableScript.Kind.CATALOG_TXN, 3, 5, 6),
            cmd(TableScript.Kind.REMOVE_ROW_DELTA, 6, 6, 11),
            cmd(TableScript.Kind.REMOVE_PARTITION_FIELD, 4, 9, 3),
            cmd(TableScript.Kind.TRANSACTION, 6, 11, 3),
            cmd(TableScript.Kind.REWRITE_FILES, 3, 10, 3)),
        List.of(cmd(TableScript.Kind.STATISTICS, 8, 2, 8)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 2, 10, 0),
            cmd(TableScript.Kind.STATISTICS, 9, 4, 1),
            cmd(TableScript.Kind.MERGE_APPEND, 6, 11, 10),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 0, 0, 2),
            cmd(TableScript.Kind.STATISTICS, 3, 8, 1)),
        true, 1, false);
  }

  /**
   * The transaction property's first failure on the 2026-12-16 fork, as printed, once the views
   * held their invariants (C36, retry keeps stale manifest seqs, through the merge): R, a table
   * transaction of an append and partition changes on a table that merges its manifests, landed
   * after the window's equality delete, which moved the sequence number and left main's data
   * manifests alone. The subject does not merge a record of more than one snapshot onto a table
   * that has moved, so it and the reference both retried through Iceberg, whose merge cache gave a
   * file of R's earlier snapshot its first attempt's sequence numbers in the later one. The two
   * runs agreed; only the invariant sees it.
   */
  @Example
  void aRetriedTransactionKeepsTheSequenceNumbersOfItsFiles() {
    anAdmittedTransactionIsWhatItsRetryWouldCommit("concern-vector", 2, false,
        LocalCatalogMode.CAS_ML, true,
        List.of(cmd(TableScript.Kind.DELETE_COLUMN, 2, 11, 10),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 2, 3, 0),
            cmd(TableScript.Kind.STAGED_APPEND, 4, 11, 0),
            cmd(TableScript.Kind.UPDATE_COLUMN, 3, 0, 4),
            cmd(TableScript.Kind.SORT_ORDER, 4, 10, 3),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 3, 2, 5),
            cmd(TableScript.Kind.RENAME_COLUMN, 4, 6, 1),
            cmd(TableScript.Kind.BRANCH_APPEND, 0, 2, 11),
            cmd(TableScript.Kind.SET_LOCATION, 2, 7, 7),
            cmd(TableScript.Kind.MERGE_APPEND, 2, 6, 2),
            cmd(TableScript.Kind.STAGED_APPEND, 11, 4, 11)),
        List.of(cmd(TableScript.Kind.EQUALITY_DELETE, 3, 8, 8),
            cmd(TableScript.Kind.SET_LOCATION, 11, 11, 4)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 1, 11, 0),
            cmd(TableScript.Kind.CHECKPOINT_APPEND, 7, 3, 5),
            cmd(TableScript.Kind.DELETE_PARTITION, 5, 0, 0),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 1, 9, 6)),
        true, 1, false);
  }

  /**
   * Soak main15cim-69f6-s-2's rebase.6 (seed 8597908166626660687), shrunk: the prefix removes the
   * table's partition field, and R, a table transaction whose writer leaves what Iceberg commits
   * once unpinned, adds it back (the table's first spec again), removes it again and overwrites.
   * Its delta changes no spec, so replay merges it over the window's partition statistics, in the
   * subject and its paged twin; Iceberg's retry refuses R's spec updates, made on the table R read,
   * and commits nothing ({@link #cancelledCommitOnce}).
   */
  @Example
  void aTransactionWhoseSpecUpdatesCancelIsMergedUnpinned() {
    anAdmittedTransactionIsWhatItsRetryWouldCommit("partition-vector", 2, true,
        LocalCatalogMode.COMPACT_ML, false,
        List.of(cmd(TableScript.Kind.INSERT_ROW_DELTA, 0, 0, 0),
            cmd(TableScript.Kind.REMOVE_PARTITION_FIELD, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.PARTITION_STATISTICS, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 2, 0, 0),
            cmd(TableScript.Kind.ADD_PARTITION_FIELD, 0, 0, 0),
            cmd(TableScript.Kind.REMOVE_PARTITION_FIELD, 0, 0, 0),
            cmd(TableScript.Kind.LONG_OVERWRITE, 0, 0, 0)),
        false, 3, false);
  }

  /**
   * Soak main15c-e994-s-1's rebase.2 (seed 4316914811413654061, try 804, fork fbde), as printed,
   * C47 (transaction expiry cleans stale view): R, a table transaction read before the window,
   * expires snapshots, and the window cherry-picks a branch's snapshot onto main. R's cleanup,
   * deferred to its commit, compared with the transaction's metadata, which lacks the pick.
   */
  @Example
  void aTransactionsExpiryKeepsTheFilesTheWindowCherryPicked() {
    anAdmittedTransactionIsWhatItsRetryWouldCommit("partition-vector", 3, true,
        LocalCatalogMode.CAS_ML, false,
        List.of(cmd(TableScript.Kind.ROLLBACK, 10, 0, 2),
            cmd(TableScript.Kind.OVERWRITE_PARTITION, 11, 8, 11),
            cmd(TableScript.Kind.SORT_ORDER, 6, 2, 2),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 10, 9, 4),
            cmd(TableScript.Kind.ROLLBACK, 3, 2, 6),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 5, 10, 7),
            cmd(TableScript.Kind.REMOVE_REF, 3, 2, 5),
            cmd(TableScript.Kind.BRANCH_APPEND, 10, 2, 3),
            cmd(TableScript.Kind.BRANCH_APPEND, 8, 8, 2)),
        List.of(cmd(TableScript.Kind.CHERRY_PICK, 2, 3, 5),
            cmd(TableScript.Kind.MERGE_ROW_DELTA, 5, 6, 10)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 2, 11, 0),
            cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 8, 3, 11),
            cmd(TableScript.Kind.DELETE_BY_NAME, 2, 4, 7),
            cmd(TableScript.Kind.REMOVE_ROW_DELTA, 11, 10, 0),
            cmd(TableScript.Kind.MERGE_ROW_DELTA, 0, 0, 6)),
        false, 0, true);
  }

  /**
   * C3's other half (gap plan 2.6): R landing after a record that itself landed on a table changed
   * since its writer read it. The window's last step is raced by an inner window of data commits,
   * through a writer of its own, just before that step's first write: the step's record merges
   * where the encoding merges it (or conflicts, and Iceberg retries it), and the encoding then
   * judges R by what it observed of that record as applied. R: a validated commit, an append, or a
   * table transaction.
   */
  @Property(tries = 300)
  void aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit(
      @ForAll("guardedEncodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("inlineManifestModes") LocalCatalogMode mode,
      @ForAll("prefixes") List<TableScript.Cmd> prefix,
      @ForAll("mergedWindows") List<TableScript.Cmd> window,
      @ForAll("innerWindows") List<TableScript.Cmd> inner,
      @ForAll("dataSteps") List<TableScript.Cmd> r,
      @ForAll boolean merging,
      @ForAll("twins") int twin) {
    check(twin, encoding, formatVersion, partitioned, mode, true, merging, List.of(), prefix,
        window, inner, namingLiveFiles(r));
  }

  /**
   * Soak main15cim-s-2's rebase.7 (seed 442350353638835211, try 1,275, manifests held in the
   * catalog): the inner racer, its handle loaded before the window, deletes a row of a file its
   * handle's manifest lists, after the window's expiry, which kept its files, removed that
   * manifest's snapshots. Its catalog had read nothing since, so it served the manifest's content
   * from its pool in the unpaged runs, and in the paged twin read it from the page of its sealed
   * block, which the expiry had deleted: the step failed there as a stale read, and the twin's
   * table missed its delete. Each racer's catalog reads the table before its step, so every run
   * rejects the stale read alike.
   */
  @Example
  void anInnerRacersStaleReadOfWhatTheWindowExpiredIsRejectedInEveryRun() {
    withManifestContent(() -> aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit(
        "partition-vector", 2, true, LocalCatalogMode.COMPACT_ML,
        List.of(cmd(TableScript.Kind.RENAME_COLUMN, 7, 4, 8),
            cmd(TableScript.Kind.LONG_OVERWRITE, 3, 5, 4),
            cmd(TableScript.Kind.REMOVE_ROW_DELTA, 0, 8, 8),
            cmd(TableScript.Kind.FAST_FORWARD, 3, 9, 2),
            cmd(TableScript.Kind.DELETE_PARTITION, 8, 10, 10),
            cmd(TableScript.Kind.MERGE_APPEND, 0, 0, 8),
            cmd(TableScript.Kind.DELETE_FILE, 7, 4, 10),
            cmd(TableScript.Kind.LONG_OVERWRITE, 11, 11, 3),
            cmd(TableScript.Kind.SORT_ORDER, 5, 1, 10),
            cmd(TableScript.Kind.OVERWRITE, 4, 0, 10)),
        List.of(cmd(TableScript.Kind.REPLACE_PARTITIONS, 10, 4, 5),
            cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 4, 0, 0),
            cmd(TableScript.Kind.ADD_COLUMN, 1, 7, 6)),
        List.of(cmd(TableScript.Kind.POSITION_DELETE, 9, 4, 5),
            cmd(TableScript.Kind.INSERT_ROW_DELTA, 2, 11, 7)),
        List.of(cmd(TableScript.Kind.DELETE_FILE, 6, 9, 9)), true, 2));
  }

  /**
   * Soak main15cim-69f6-s-5's rebase.6 (seed -2571604499270549872, try 1,844, manifests held in
   * the catalog), C47 (transaction expiry cleans stale view): the prefix's replace leaves a staged
   * append's snapshot off main, the window cherry-picks it onto main, and R, a table transaction
   * read before the pick, expires that snapshot. The catalog merges R's expiry past the pick, and
   * Iceberg's cleanup of R's expiry, deferred to the transaction's commit, compared with the
   * transaction's metadata, which lacks the pick: it deleted the data file main's snapshot holds.
   * It compares with the table as committed.
   */
  @Example
  void aTransactionsExpiryMergedPastACherryPickKeepsThePicksFiles() {
    withManifestContent(() -> aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit(
        "manifest-window", 3, false, LocalCatalogMode.APPEND_ML,
        List.of(cmd(TableScript.Kind.RETENTION, 5, 6, 8),
            cmd(TableScript.Kind.STAGED_APPEND, 8, 3, 3),
            cmd(TableScript.Kind.SORT_ORDER, 2, 7, 11),
            cmd(TableScript.Kind.REPLACE, 9, 2, 2),
            cmd(TableScript.Kind.OVERWRITE_PARTITION, 9, 5, 10),
            cmd(TableScript.Kind.EQUALITY_DELETE, 8, 4, 5),
            cmd(TableScript.Kind.UPDATE_COLUMN, 6, 9, 1),
            cmd(TableScript.Kind.SORT_ORDER, 1, 2, 7),
            cmd(TableScript.Kind.REMOVE_REF, 11, 6, 7),
            cmd(TableScript.Kind.SET_LOCATION, 8, 1, 2)),
        List.of(cmd(TableScript.Kind.CHERRY_PICK, 1, 1, 0),
            cmd(TableScript.Kind.SET_LOCATION, 10, 1, 9),
            cmd(TableScript.Kind.REMOVE_PROPERTY, 11, 10, 11)),
        List.of(cmd(TableScript.Kind.MERGE_APPEND, 10, 2, 5)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 2, 5, 0),
            cmd(TableScript.Kind.MERGE_ROW_DELTA, 4, 11, 3),
            cmd(TableScript.Kind.DELETE_BY_NAME, 3, 6, 5),
            cmd(TableScript.Kind.REMOVE_REF, 8, 2, 2),
            cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 6, 11, 11)), false, 0));
  }

  /**
   * Soak main15cim-a3f5-s-3's rebase.6 (seed -8999108647399763662), shrunk: a rollback leaves main
   * on a snapshot the twin's sealing line has passed, the window's last step and R both build on
   * it, and the inner racer advances main. The twin refuses the last step as sealed, and its
   * writer's retry merges the inner racer's delete manifest with its own, where the subject's
   * catalog landed it as sent; R's merged append then meets that drop in the twin only ("ref:
   * dropped manifests", the encoding judging before the sealing check) and lands on its retry. R's
   * rejections in the twin beyond the subject's stand once the twin refused a commit of the window
   * as sealed ({@link #admission}).
   */
  @Example
  void aWindowCommitTheTwinRefusedAsSealedLetsRsMoreRejectionsThereStand() {
    aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit("partition-vector", 2, false,
        LocalCatalogMode.COMPACT_ML,
        List.of(cmd(TableScript.Kind.MERGE_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.DELETE_PARTITION, 0, 0, 1),
            cmd(TableScript.Kind.MERGE_ROW_DELTA, 0, 0, 0),
            cmd(TableScript.Kind.ROLLBACK, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.EQUALITY_DELETE, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.EQUALITY_DELETE, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.MERGE_APPEND, 0, 0, 0)), true, 3);
  }

  /**
   * Soak main15c-s-7's rebase.4, as printed (seed -8093285030437933653, try 587): the inner racer
   * removes the table's last data files and adds an equality delete in partition 6, and the
   * window's last step, a deletion vector in partition 2, lands after it: merged in the subject,
   * where its delete manifest stays apart from the racer's; retried in the reference, which merges
   * the two into one manifest whose partitions span 2 to 6. R, a replacement of partition 4,
   * conflicts in both, and Iceberg's retry commits it in both. A merging commit drops the delete
   * files older than every data file it keeps only from a manifest it filters for another reason
   * (Iceberg's #11131): the reference's retry filtered the spanning manifest, which may hold
   * partition 4, and dropped the equality delete; the subject's did not filter the racer's, which
   * holds only partition 6, and kept it. The delete applies to no row in either: a retried R's
   * snapshots are compared without such deletes ({@link
   * TableViews#logical(org.apache.iceberg.Table, java.util.Set, long, java.util.Set)}).
   */
  @Example
  void aRetryAfterAMergedRecordKeepsOrDropsADeleteNoRowNeeds() {
    aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit(
        "partition-vector", 2, true, LocalCatalogMode.CAS_ML,
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 6, 9),
            cmd(TableScript.Kind.STATISTICS, 10, 11, 7),
            cmd(TableScript.Kind.CATALOG_TXN, 2, 5, 7),
            cmd(TableScript.Kind.UPGRADE, 11, 2, 9),
            cmd(TableScript.Kind.RENAME_COLUMN, 7, 9, 1)),
        List.of(cmd(TableScript.Kind.LONG_OVERWRITE, 9, 8, 11),
            cmd(TableScript.Kind.SORT_ORDER, 1, 4, 7),
            cmd(TableScript.Kind.POSITION_DELETE, 6, 6, 3)),
        List.of(cmd(TableScript.Kind.DELETE_FILE, 10, 8, 6),
            cmd(TableScript.Kind.EQUALITY_DELETE, 1, 8, 5)),
        List.of(cmd(TableScript.Kind.REPLACE_PARTITIONS, 11, 8, 11)), true, 4);
  }

  /**
   * {@code step} with each delete by name naming only a live file of R's table ({@code b % 3} 0).
   * R's data file for a name its table lacks takes the partition of R's command, which need not be
   * the one the window's writer gives the file of that name; Iceberg's delete of a data file finds
   * the file only in a manifest whose partitions can hold the one the data file names, so whether
   * R's retry deletes it depends on the manifests' layout, which the window's last step, merged in
   * the subject and retried in the reference, leaves differently. Such a delete lands only where
   * its branch has not moved under every encoding (Bug 175 (delete of unseen file merged)), so
   * nothing here judges it; {@link #aDeleteOfAFileItsTableLacksIsWhatItsRetryWouldCommit} names
   * such files, in the partition the window gives them.
   */
  private static List<TableScript.Cmd> namingLiveFiles(List<TableScript.Cmd> step) {
    List<TableScript.Cmd> named = new ArrayList<>();
    for (TableScript.Cmd cmd : step) {
      named.add(cmd.kind != TableScript.Kind.DELETE_BY_NAME ? cmd
          : new TableScript.Cmd(cmd.kind, cmd.a, cmd.b - cmd.b % 3, cmd.c));
    }
    return named;
  }

  /**
   * Round main11-s-1's rebase.4, as printed: R deletes by name, through a row delta, a file the
   * window's merge append adds after R read the table, and its data file for that name takes the
   * partition of R's command, not the one the window gives the file. Iceberg's delete finds a file
   * only in a manifest whose partitions can hold the one its data file names: the reference's retry
   * of the window's append, after the inner racer, merged the file into a manifest that spans both,
   * where the subject's merge of its record kept it in a manifest of its own, so R's retry deleted
   * it in the reference and not in the subject. R names only live files here ({@link
   * #namingLiveFiles}).
   */
  @Example
  void aDeleteByNameAfterAMergedRecordNamesALiveFile() {
    aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit("partition-vector", 2, true,
        LocalCatalogMode.COMPACT_ML,
        List.of(cmd(TableScript.Kind.CREATE_TAG, 5, 11, 0),
            cmd(TableScript.Kind.REMOVE_ROW_DELTA, 1, 4, 10),
            cmd(TableScript.Kind.BRANCH_APPEND, 3, 8, 10),
            cmd(TableScript.Kind.DELETE_FILE, 11, 2, 11),
            cmd(TableScript.Kind.UPGRADE, 1, 0, 6)),
        List.of(cmd(TableScript.Kind.MERGE_APPEND, 8, 10, 9)),
        List.of(cmd(TableScript.Kind.OVERWRITE_PARTITION, 1, 4, 0),
            cmd(TableScript.Kind.POSITION_DELETE, 2, 5, 3)),
        List.of(cmd(TableScript.Kind.DELETE_BY_NAME, 7, 7, 0)),
        true, 0);
  }

  /**
   * Round main8-s-1's rebase.10, as printed: the window's branch append moves the subject's table
   * to a metadata file and its property change brings it back inline, without the inline list of
   * R's parent; R, a merge append that removes its parent's manifests by index, met that first as
   * "the parent's list whose manifests it removes by index is gone", which is no reason of the
   * table's storage, where the paged twin's smaller update stayed inline and admitted R. A parent
   * the table keeps without its inline list is refused as the finalization's check refuses it
   * (soak main2im-s-3, {@link #byKind}).
   */
  @Example
  void aRemovalByIndexAfterAMoveDroppedItsParentsListIsRefusedForTheStorage() {
    aMergedAppendAfterAnUpgradeIsWhatItsRetryWouldCommit(true, LocalCatalogMode.APPEND_ML,
        List.of(cmd(TableScript.Kind.BRANCH_APPEND, 1, 4, 11),
            cmd(TableScript.Kind.FAST_APPEND, 1, 11, 8),
            cmd(TableScript.Kind.BRANCH_APPEND, 2, 7, 2),
            cmd(TableScript.Kind.UPGRADE, 0, 0, 0),
            cmd(TableScript.Kind.STAGED_APPEND, 1, 4, 8),
            cmd(TableScript.Kind.POSITION_DELETE, 0, 10, 3),
            cmd(TableScript.Kind.STAGED_APPEND, 4, 2, 6),
            cmd(TableScript.Kind.LONG_OVERWRITE, 3, 0, 10)),
        List.of(cmd(TableScript.Kind.BRANCH_APPEND, 8, 5, 10),
            cmd(TableScript.Kind.SET_PROPERTY, 0, 8, 1)),
        cmd(TableScript.Kind.MERGE_APPEND, 10, 8, 0), true, 2);
  }

  /**
   * Round p42-r0p's rebase.8, shrunk (seed 8411631105837026194): the window's last step, a
   * column update Iceberg refuses as it stages, writes nothing, so the inner racer, which runs at
   * that step's first write, never runs; R, a transaction that comes to an expiry, merges onto the
   * window's append. The expiry's reference ran the inner racer whatever the step did, and so held
   * two commits the subject never saw.
   */
  @Example
  void anExpiryAfterALastStepThatWroteNothingSeesNoInnerRacer() {
    aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit("concern-vector", 2, true,
        LocalCatalogMode.APPEND_ML,
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.UPDATE_COLUMN, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.INSERT_ROW_DELTA, 4, 5, 10),
            cmd(TableScript.Kind.REWRITE_FILES, 9, 2, 4)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 0, 10, 0),
            cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 2, 10, 7),
            cmd(TableScript.Kind.POSITION_DELETE, 10, 5, 3)),
        true, 0);
  }

  /**
   * Round p42-r0p's rebase.4, shrunk (seed -8302039730715590902): the window's last step creates
   * a branch, and the inner racer's commits land just before its write, so the branch create, which
   * Iceberg commits once, fails on the changed table; R, a transaction that comes to an expiry,
   * then merges. The expiry's reference ran the inner racer before the step, which then created
   * the branch on the snapshot R chose, and so failed R.
   */
  @Example
  void anExpiryAfterALastStepTheInnerRacerFailedSeesNoBranch() {
    aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit("concern-vector", 2, true,
        LocalCatalogMode.APPEND_ML,
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
            cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.CREATE_BRANCH, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.INSERT_ROW_DELTA, 2, 5, 1),
            cmd(TableScript.Kind.FAST_APPEND, 7, 6, 4)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 0, 10, 0),
            cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 5, 8, 4),
            cmd(TableScript.Kind.REWRITE_FILES, 6, 1, 10)),
        false, 0);
  }

  /**
   * Round p42b-r1p's rebase.8 (seed -2321216682301077338): under concern-vector, the subject's
   * table is a pointer table when R lands, so R's record is a metadata location, which the window
   * changed ("whole: a metadata location"); the twin, paged at block 1 and window 1, keeps the
   * table inline, where R's delta meets the window's expiry ("concern: snapshot removal"). Both
   * retry and commit as their references; the twin's rejection stands for the subject's, which
   * was for its record's kind.
   */
  @Example
  void aTwinKeptInlineMayRejectForAConcernWhereTheSubjectRejectsAMetadataLocation() {
    aCommitRacingItsGuardsIsWhatItsRetryWouldCommit("concern-vector", 2, false,
        LocalCatalogMode.COMPACT_ML,
        List.of(cmd(TableScript.Kind.STAGED_APPEND, 2, 5, 8),
            cmd(TableScript.Kind.REMOVE_PARTITION_FIELD, 7, 5, 2),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 5, 4, 6),
            cmd(TableScript.Kind.CHERRY_PICK, 8, 5, 8),
            cmd(TableScript.Kind.CREATE_BRANCH, 6, 11, 2),
            cmd(TableScript.Kind.UPGRADE, 8, 5, 0),
            cmd(TableScript.Kind.STATISTICS, 8, 1, 4),
            cmd(TableScript.Kind.EQUALITY_DELETE, 1, 7, 0),
            cmd(TableScript.Kind.REMOVE_PROPERTY, 0, 2, 7),
            cmd(TableScript.Kind.CHECKPOINT_APPEND, 3, 5, 3),
            cmd(TableScript.Kind.REPLACE, 2, 2, 3),
            cmd(TableScript.Kind.STAGED_APPEND, 0, 5, 6),
            cmd(TableScript.Kind.FAST_APPEND, 10, 5, 7)),
        List.of(cmd(TableScript.Kind.OVERWRITE_PARTITION, 4, 0, 6),
            cmd(TableScript.Kind.EQUALITY_DELETE, 8, 1, 5),
            cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 10, 0, 19)),
        cmd(TableScript.Kind.BRANCH_APPEND, 6, 7, 10),
        true, 2);
  }

  /**
   * Soak main6-s-1's rebase job (seed 3319864448160498606): R, an expiry, read version 9; the
   * window's staged append moved the subject's table to a metadata file, which stamps every
   * concern, ref and partition ({@code ConcernEncoding.observe}), and its delete brought it back
   * inline. R met the schema's stamp first ("concern: schema"). The twin, paged at block 1 and
   * window 0, kept the table inline, so the window's records stamped what they changed, and R met
   * its tag's creation ("ref: reset (any ref)"). Each rejected R once and committed its retry.
   */
  @Example
  void aTwinKeptInlineMayRejectForARefWhereTheSubjectRejectsForAConcern() {
    anAdmittedCommitIsWhatItsRetryWouldCommit("concern-vector", 2, false,
        LocalCatalogMode.COMPACT_ML, true,
        List.of(cmd(TableScript.Kind.CREATE_TAG, 11, 3, 11),
            cmd(TableScript.Kind.DELETE_PARTITION, 9, 1, 2),
            cmd(TableScript.Kind.REMOVE_PARTITION_FIELD, 0, 1, 8),
            cmd(TableScript.Kind.OVERWRITE, 2, 2, 5),
            cmd(TableScript.Kind.UPGRADE, 4, 0, 9),
            cmd(TableScript.Kind.BRANCH_APPEND, 6, 7, 7),
            cmd(TableScript.Kind.FAST_APPEND, 2, 8, 11),
            cmd(TableScript.Kind.CHERRY_PICK, 4, 0, 5),
            cmd(TableScript.Kind.RENAME_COLUMN, 10, 1, 5),
            cmd(TableScript.Kind.EQUALITY_DELETE, 10, 9, 4)),
        List.of(cmd(TableScript.Kind.STAGED_APPEND, 3, 7, 8),
            cmd(TableScript.Kind.DELETE_FILE, 0, 1, 1),
            cmd(TableScript.Kind.CREATE_TAG, 10, 2, 5)),
        cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 11, 3, 0),
        true, 1, true);
  }

  /**
   * Soak main6-s-1's rebase job (seed 8621258008858047618), C46 (replace keeps dropped columns'
   * properties): the window sets the metrics mode of an added column, c0, then replaces the table
   * with a schema without it. On 1.12.0 the replace kept the key, so R, a property set by key,
   * merged where Iceberg's retry failed on it ({@code MetricsConfig.validate}); the replace drops
   * it, and both commit R.
   */
  @Example
  void aPropertyChangeAfterAReplaceThatDroppedAColumnsMetricsMode() {
    anAdmittedCommitIsWhatItsRetryWouldCommit("blind-append", 3, false,
        LocalCatalogMode.COMPACT_ML, false,
        List.of(cmd(TableScript.Kind.REPLACE, 5, 4, 11),
            cmd(TableScript.Kind.PARTITION_STATISTICS, 4, 9, 0),
            cmd(TableScript.Kind.INSERT_ROW_DELTA, 2, 10, 10),
            cmd(TableScript.Kind.ADD_COLUMN, 0, 4, 8),
            cmd(TableScript.Kind.DELETE_FILE, 10, 5, 4),
            cmd(TableScript.Kind.FAST_APPEND, 3, 4, 10)),
        List.of(cmd(TableScript.Kind.SET_PROPERTY, 9, 10, 10),
            cmd(TableScript.Kind.REPLACE, 6, 11, 0),
            cmd(TableScript.Kind.SORT_ORDER, 10, 0, 8)),
        cmd(TableScript.Kind.BIG_PROPERTY, 7, 4, 8),
        true, 0, true);
  }

  /**
   * A soak round's failure (p46b-s-3, seed 4693771576957757802): the window's replace drops the
   * source column of the spec R's merge append writes in, so the manifest Iceberg's retry writes
   * there carries a schema its own spec does not bind to. Read with the table's specs, R's retry
   * adds the files the subject's merged record adds.
   */
  @Example
  void aMergedAppendInASpecAReplaceUnboundIsWhatItsRetryWouldCommit() {
    aMergedAppendAfterAnUpgradeIsWhatItsRetryWouldCommit(false, LocalCatalogMode.APPEND_ML,
        List.of(cmd(TableScript.Kind.BRANCH_APPEND, 2, 0, 11),
            cmd(TableScript.Kind.UPGRADE, 0, 0, 0),
            cmd(TableScript.Kind.RETENTION, 11, 4, 4),
            cmd(TableScript.Kind.UPDATE_COLUMN, 10, 1, 1),
            cmd(TableScript.Kind.OVERWRITE_PARTITION, 5, 3, 5),
            cmd(TableScript.Kind.ADD_PARTITION_FIELD, 7, 9, 3)),
        List.of(cmd(TableScript.Kind.CREATE_TAG, 0, 3, 4),
            cmd(TableScript.Kind.REPLACE, 5, 5, 7),
            cmd(TableScript.Kind.FAST_APPEND, 1, 0, 3)),
        cmd(TableScript.Kind.MERGE_APPEND, 11, 6, 4),
        true, 0);
  }

  /**
   * A local run's failure, shrunk (seed 6660590359269485550): the window's last step, an equality
   * delete, merges onto the inner racer's removal of the table's data files and keeps the
   * manifests that removal left without live files, which Iceberg's retry drops. R, a transaction
   * of a fast append and a delete by filter, retries through Iceberg after a conflict. Every live
   * data file is newer than the equality delete: R's retry dropped it on the reference, and kept
   * it on the subject, where it took the kept manifests' sequence numbers for data's (Iceberg
   * issue C41).
   */
  @Example
  void aDeleteAfterManifestsWithoutLiveFilesDropsTheDeletesNoRowNeeds() {
    aCommitAfterAMergedRecordIsWhatItsRetryWouldCommit("partition-vector", 2, false,
        LocalCatalogMode.APPEND_ML,
        List.of(cmd(TableScript.Kind.CREATE_TAG, 8, 4, 8),
            cmd(TableScript.Kind.BIG_PROPERTY, 5, 1, 0),
            cmd(TableScript.Kind.FAST_APPEND, 5, 0, 0),
            cmd(TableScript.Kind.REPLACE_PARTITIONS, 5, 0, 8),
            cmd(TableScript.Kind.REMOVE_REF, 6, 4, 6)),
        List.of(cmd(TableScript.Kind.LONG_OVERWRITE, 8, 3, 3),
            cmd(TableScript.Kind.FAST_FORWARD, 5, 3, 3),
            cmd(TableScript.Kind.EQUALITY_DELETE, 8, 8, 2)),
        List.of(cmd(TableScript.Kind.DELETE_FILE, 0, 6, 8)),
        List.of(cmd(TableScript.Kind.TRANSACTION, 0, 4, 0),
            cmd(TableScript.Kind.FAST_APPEND, 7, 0, 5),
            cmd(TableScript.Kind.DELETE_PARTITION, 2, 2, 6)),
        false, 4);
  }

  /**
   * An equality delete committed with the removal of a whole file (a row delta's {@code
   * removeRows}), which leaves that file's manifest without live files at the delete's sequence
   * number, then an append in the same partition; R, on another partition, removes its data. Every
   * live data file is then newer than the delete, which R's retry drops, so R's record, which
   * keeps it, may not merge: a merge that took the manifest without live files for data as old as
   * the delete admitted it (Iceberg issue C41's fix makes the retry skip such manifests).
   */
  @Example
  void aRemovalPastAManifestWithoutLiveFilesMergesOnlyWhereItsRetryDropsNothing() {
    check(0, "partition-vector", 2, true, LocalCatalogMode.APPEND_ML, true, false, List.of(),
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.FAST_APPEND, 4, 0, 1),
            cmd(TableScript.Kind.REMOVE_ROW_DELTA, 3, 0, 1),
            cmd(TableScript.Kind.FAST_APPEND, 4, 0, 1)),
        cmd(TableScript.Kind.DELETE_PARTITION, 0, 0, 0));
  }

  private static TableScript.Cmd cmd(TableScript.Kind kind, int a, int b, int c) {
    return new TableScript.Cmd(kind, a, b, c);
  }

  /**
   * The oracle of serializable reads (docs/CATALOG_TRANSACTIONS.md, "No false negatives"): R, a
   * serializable catalog transaction, scans a ref of table T (main, another branch or a tag) under
   * a row filter on {@code cat}, then appends to table U, appends to T, or writes nothing. A window
   * of one to four commands commits on T through another catalog after R read it: some before R's
   * commit reads the catalog (which checks R's read), the rest just before R's record is written
   * (where the conflict encoding judges its read witness or pin); a read-only R writes no record,
   * so its whole window runs before its commit. If the catalog admits R, the rows of its ref under
   * its filter where R took effect ({@link TableViews#rows}) must be the rows its scan read, read
   * with the same schema: no false negative. A catalog may reject more: the statistics count, per encoding and table
   * storage, the reads it rejected whose rows had not changed (false positives), with their
   * reasons.
   */
  @Property(tries = 500)
  void anAdmittedReadSeesTheRowsItRead(
      @ForAll("encodings") String encoding,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("modes") LocalCatalogMode mode,
      @ForAll("readWitnesses") boolean witness,
      @ForAll("readPrefixes") List<TableScript.Cmd> prefix,
      @ForAll("readers") Reader r,
      @ForAll("readWindows") List<TableScript.Cmd> window,
      @ForAll("placements") Placement placement,
      @ForAll boolean merging) {
    String[] outcome = verifyRead(encoding, formatVersion, partitioned, mode, witness, merging,
        prefix, r, window, placement);
    String storage = mode.inlineML ? "inline ML" : mode.inlineTM ? "inline TM" : "pointer";
    if (outcome[1].startsWith(Writes.SAME_TABLE.name())) {
      // a rejection may be its append's: a conflict of the delta, or of an update pinned
      Statistics.label("R's read beside its append to T").collect(encoding, storage, outcome[0]);
    } else {
      Statistics.label("R's read, " + encoding).collect(storage, outcome[0]);
    }
    Statistics.label("R").collect(outcome[1]);
    Statistics.label("rows R read").collect(outcome[2]);
    Statistics.label("R's ref in the window").collect(outcome[4], outcome[0]);
    if (outcome[3] != null) {
      Statistics.label("false positives").collect(encoding, outcome[3]);
    }
  }

  /**
   * Soak p33-s: a replace leaves main without a snapshot, so R's append starts main afresh, and
   * the window gives main a head. Unpaged, the replace's full update moved the table to a metadata
   * file, and R's record met it there ("merge: a pointer table"); in the twin paged at block 1,
   * window 0 the table stayed inline, and the encoding refused the delta, which resets main
   * ("whole"). Each rejected R once and committed its retry: the twin's rejection is one the
   * subject's, for its record's kind, stands for ({@link #admission}).
   */
  @Example
  void aTwinRejectsWhatTheSubjectRejectedOnAPointerTable() {
    List<TableScript.Cmd> prefix = List.of(
        new TableScript.Cmd(TableScript.Kind.CREATE_BRANCH, 4, 7, 8),
        new TableScript.Cmd(TableScript.Kind.FAST_APPEND, 11, 3, 6),
        new TableScript.Cmd(TableScript.Kind.BRANCH_APPEND, 1, 11, 5),
        new TableScript.Cmd(TableScript.Kind.CREATE_BRANCH, 4, 0, 1),
        new TableScript.Cmd(TableScript.Kind.UPGRADE, 0, 0, 0),
        new TableScript.Cmd(TableScript.Kind.ADD_COLUMN, 0, 6, 1),
        new TableScript.Cmd(TableScript.Kind.CHECKPOINT_APPEND, 7, 8, 9),
        new TableScript.Cmd(TableScript.Kind.EQUALITY_DELETE, 0, 5, 4),
        new TableScript.Cmd(TableScript.Kind.REPLACE, 3, 4, 9));
    List<TableScript.Cmd> window = List.of(
        new TableScript.Cmd(TableScript.Kind.INSERT_ROW_DELTA, 0, 10, 7),
        new TableScript.Cmd(TableScript.Kind.ROLLBACK, 10, 3, 1),
        new TableScript.Cmd(TableScript.Kind.BRANCH_APPEND, 1, 7, 6));
    aMergedAppendAfterAnUpgradeIsWhatItsRetryWouldCommit(true, LocalCatalogMode.CAS_ML, prefix,
        window, new TableScript.Cmd(TableScript.Kind.MERGE_APPEND, 1, 7, 10), false, 1);
  }

  /**
   * Round p12-r0p's rebase job, shrunk (seed -6056536446781838245): a prefix that partitions by
   * {@code day(ts)}, replaces the table with a schema without {@code ts} (the old spec stays), then
   * cherry-picks a snapshot of the old spec onto main and rewrites one of its files. The rewrite's
   * manifest of the removed file carries the old spec and the new schema, which do not bind
   * together, and the oracle's lineage, reading the rewrite's files with the spec each manifest
   * carries, failed: {@code ValidationException: Cannot find source column for partition field:
   * 1001: ts_day: day(4)}.
   */
  @Example
  void aRewriteInASpecWhoseSourceColumnAReplaceDropped() {
    List<TableScript.Cmd> prefix = new ArrayList<>();
    prefix.add(new TableScript.Cmd(TableScript.Kind.ADD_PARTITION_FIELD, 0, 3, 0));
    for (int i = 0; i < 5; i++) {
      prefix.add(new TableScript.Cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0));
    }
    prefix.add(new TableScript.Cmd(TableScript.Kind.REPLACE, 1, 0, 0));
    prefix.add(new TableScript.Cmd(TableScript.Kind.FAST_APPEND, 0, 0, 8));
    prefix.add(new TableScript.Cmd(TableScript.Kind.CHERRY_PICK, 5, 1, 5));
    prefix.add(new TableScript.Cmd(TableScript.Kind.REWRITE_FILES, 10, 3, 9));
    prefix.add(new TableScript.Cmd(TableScript.Kind.CREATE_BRANCH, 2, 11, 11));
    prefix.add(new TableScript.Cmd(TableScript.Kind.FAST_FORWARD, 10, 11, 23));
    List<TableScript.Cmd> window = List.of(
        new TableScript.Cmd(TableScript.Kind.EQUALITY_DELETE, 8, 10, 10),
        new TableScript.Cmd(TableScript.Kind.OVERWRITE, 1, 11, 3),
        new TableScript.Cmd(TableScript.Kind.CREATE_TAG, 7, 0, 10));
    verifyRead(LamportEncoding.NAME, 2, true, LocalCatalogMode.APPEND, true, false, prefix,
        new Reader(1, Expressions.alwaysTrue(), true, Writes.OTHER_TABLE, 1), window,
        Placement.BEFORE_THE_COMMIT);
  }

  /**
   * The oracle of a catalog transaction's writes (errata D12): its record is what its members,
   * committed table by table, commit. R is a catalog transaction of two to four table commands,
   * alternating over the prefix's table and a second table another prefix built ({@link
   * TableScript.Kind#CATALOG_TXN}), serializable or not; just before R's record is written, a
   * window commits to each table (to one of them, a time in four, none). The reference runs the
   * same, R's members staged on the same read as one Iceberg table transaction a table, committed
   * after the windows, the first table's first ({@link TableScript.Runner#asTableTransactions}):
   * Iceberg's {@code BaseTransaction} retry applies each table's members again on the table as it
   * is. Then:
   *
   * <ul>
   *   <li>a record the catalog admits must be one both references commit, and each table must be
   *       logically equal to its reference's ({@link TableViews#logical}): no false negative, and
   *       a record composed as its members commit, whether the windows changed the tables or not;
   *   <li>a record the catalog rejects must leave both tables as the windows left them, all or
   *       nothing, and only where a window changed one; where the references commit, it is a false
   *       positive (a member Iceberg commits once, which a transaction pins; more than one
   *       snapshot on a table that moved; a read a window changed), counted by reason;
   *   <li>a transaction refused before its record is written must be refused alike in the
   *       reference.
   * </ul>
   *
   * <p>The reference runs first: a try whose members do not apply as table transactions (none
   * staged, one that changed nothing or that Iceberg refused as it staged: {@link
   * TableScript.Runner#refusingSkippedMembers}) is passed over, counted by why. The members are
   * {@link #transactions}' but expiries, whose merge removes the snapshots they chose on their
   * base where Iceberg's retry chooses again ({@link #aMergedExpiryRemovesWhatItChoseOnItsBase}),
   * and but what an Iceberg table transaction refuses ({@link #NOT_IN_TABLE_TRANSACTIONS}): its
   * table neither scans nor manages snapshots.
   *
   * <p>A record merges on a table that moved only where its encoding sees past what moved it and
   * its members are of what it merges, and only in an inline-ML catalog for a data commit, whose
   * list an inline-TM catalog writes as a file on its branch's head. So the race is drawn with its
   * encoding ({@link #txnRaces}), the merging encodings four times as often as the two lamports:
   * each window, half the time, of the changes that encoding sees past ({@link #mergesPast}), and
   * the members, half the time, of the commits it merges ({@link #mergeable}); inline-ML catalogs
   * three times as often as inline-TM; most prefixes end with an append, so main has a head that a
   * first commit would otherwise reset; and two members, one a table, twice as often as three or
   * four, which put two snapshots on a table, refused where it moved. At 1,000 tries (2026-12-18,
   * locally): 15% admitted on a table that moved (3.7% before these draws), 3% with neither moved,
   * 9% passed over.
   *
   * <p>Each table's part of the record is built as a
   * table commit's, which {@link #anAdmittedTransactionIsWhatItsRetryWouldCommit} checks; this
   * checks what is the transaction's own: one record over two tables that moved, the version each
   * is staged on, and what it pins.
   */
  @Property(tries = 300)
  void anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable(
      @ForAll("txnRaces") TxnRace race,
      @ForAll @IntRange(min = 2, max = 3) int formatVersion,
      @ForAll boolean partitioned,
      @ForAll("txnModes") LocalCatalogMode mode,
      @ForAll boolean pinned,
      @ForAll("txnPrefixes") List<TableScript.Cmd> prefix,
      @ForAll("txnPrefixes") List<TableScript.Cmd> otherPrefix,
      @ForAll boolean merging,
      @ForAll boolean propertyMerge) {
    String encoding = race.encoding();
    withPropertyMerge(propertyMerge, () -> {
      String[] outcome = verifyCatalogTransaction(encoding, formatVersion, partitioned, mode,
          pinned, merging, prefix, otherPrefix, race.window(), race.otherWindow(), race.r());
      Statistics.label("R on raced tables")
          .collect(pinned ? encoding : encoding + ", unpinned", outcome[0]);
      Statistics.label("the tables the windows changed").collect(outcome[1]);
      if (outcome[2] != null) {
        Statistics.label("false positives, " + encoding).collect(outcome[2]);
      }
      if (outcome[3] != null) {
        Statistics.label("why R's members do not apply as table transactions")
            .collect(outcome[3]);
      }
    });
  }

  /**
   * Bug 206 (txn table blind to its own writes), as the oracle first found it, shrunk: R's members
   * run on the tables R loaded before its first write, and its overwrite of the first validates
   * from the snapshot that table reads. The table read the version R loaded, without R's equality
   * delete, so the overwrite failed on R's own delete file as it staged, where R's members,
   * committed table by table, commit. Under lamport, R's record is rejected: the window changed
   * the second table.
   */
  @Example
  void aCatalogTransactionsTableReadsWhatItStagedSinceItsLoad() {
    String[] outcome = verifyCatalogTransaction(LamportEncoding.NAME, 2, false,
        LocalCatalogMode.APPEND_TM, true, false,
        List.of(cmd(TableScript.Kind.STAGED_APPEND, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)), List.of(),
        List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)),
        List.of(cmd(TableScript.Kind.CATALOG_TXN, 1, 4, 0),
            cmd(TableScript.Kind.EQUALITY_DELETE, 9, 11, 8),
            cmd(TableScript.Kind.DELETE_PARTITION, 0, 1, 0),
            cmd(TableScript.Kind.LONG_OVERWRITE, 10, 1, 0)));
    if (!outcome[0].equals("rejected, its members commit table by table (false positive)")) {
      throw new AssertionError("R " + outcome[0]);
    }
  }

  /**
   * One try of {@link #anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable}. Returns
   * how R's record went, the tables the windows changed, and why a record whose references
   * committed was rejected (null if none was).
   */
  static String[] verifyCatalogTransaction(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> otherPrefix,
      List<TableScript.Cmd> window,
      List<TableScript.Cmd> otherWindow,
      List<TableScript.Cmd> r) {
    if (TableScript.steps(r).size() != 1 || r.get(0).kind != TableScript.Kind.CATALOG_TXN) {
      throw new IllegalArgumentException("R is not one catalog transaction: " + r);
    }
    CLOCK.set(new ClockSteps());
    StringBuilder trace = new StringBuilder(String.format(
        "v%d %s, %s, %s%s%s%s%nprefix %s%nthe other table's prefix %s%nwindow %s%n"
            + "the other table's window %s%nR %s%n",
        formatVersion, partitioned ? "partitioned" : "unpartitioned", mode, encoding,
        pinned ? "" : ", R's writer leaves commit-once unpinned",
        PROPERTY_MERGE.get() ? ", R's writer changes properties by key" : "",
        merging ? ", merging manifests of several files" : "",
        prefix, otherPrefix, window, otherWindow, r));
    Map<String, String> form = PROPERTY_MERGE.get()
        ? Map.of(LogCatalogProperties.PROPERTY_MERGE, "true") : Map.of();
    StringBuilder referenceTrace = new StringBuilder();
    TxnRun reference = TxnRun.of(LamportEncoding.NAME, mode, formatVersion, partitioned, true,
        merging, prefix, otherPrefix, window, otherWindow, r, true, referenceTrace, Map.of());
    // Members that do not apply as table transactions: one that changed nothing (its record
    // carries nothing of it, where the retry commits it again, with effect), or that Iceberg's
    // transaction table refuses (a scan, snapshot management), which a catalog transaction's runs
    if (!reference.raced && reference.failure instanceof TableScript.NotApplicable) {
      String why = reference.failure.getMessage();
      return new String[] {"R's members do not apply as table transactions", "-", null,
          why.replaceAll("\\([0-9]+,[0-9]+,[0-9]+\\)", "")};
    }
    TxnRun subject = TxnRun.of(encoding, mode, formatVersion, partitioned, pinned, merging,
        prefix, otherPrefix, window, otherWindow, r, false, trace, form);
    String both = trace + "the reference:\n" + referenceTrace;
    for (int t = 0; t < TxnRun.TABLES.size(); t++) {
      String which = "table " + TxnRun.TABLES.get(t) + "\n" + both;
      holdsInvariants("subject", subject.views.get(t), which);
      holdsInvariants("reference", reference.views.get(t), which);
    }
    String changed = subject.changed.isEmpty() ? "none"
        : subject.changed.size() == 2 ? "both" : subject.changed.get(0);
    String outcome;
    String falsePositive = null;
    if (!subject.raced) {
      outcome = "R wrote nothing";
      if (reference.raced || !sameOutcome(subject.failure, reference.failure)) {
        throw new AssertionError(String.format(
            "R %s before its record was written, but its members %s table by table%n%s",
            subject.failure == null ? "committed" : "failed (" + subject.failure + ")",
            reference.failure == null ? "committed" : "failed (" + reference.failure + ")",
            both));
      }
    } else if (subject.failure == null) {
      outcome = subject.changed.isEmpty() ? "admitted, the windows left the tables as R read them"
          : "admitted on a changed table";
      if (reference.failure != null) {
        throw new AssertionError(String.format(
            "the subject admitted R%s, but its members committed table by table fail: %s%n%s",
            subject.changed.isEmpty() ? "" : " on a changed table", reference.failure, both));
      }
      for (int t = 0; t < TxnRun.TABLES.size(); t++) {
        List<String> differences = TableViews.differences(
            withoutClockOrder(reference.views.get(t)), withoutClockOrder(subject.views.get(t)),
            "reference", "subject");
        if (!differences.isEmpty()) {
          throw new AssertionError("table " + TxnRun.TABLES.get(t)
              + " differs from its reference's, its members committed table by table:\n  "
              + String.join("\n  ", differences.subList(0, Math.min(4, differences.size())))
              + "\n" + both);
        }
      }
    } else {
      if (subject.touched) {
        throw new AssertionError(String.format(
            "the subject rejected R (%s), but R changed a table%n%s", subject.failure, both));
      }
      if (subject.changed.isEmpty()) {
        throw new AssertionError(String.format(
            "the subject rejected R (%s), but the windows left the tables as R read them%n%s",
            subject.failure, both));
      }
      if (reference.failure == null) {
        outcome = "rejected, its members commit table by table (false positive)";
        falsePositive = subject.reasons.isEmpty() ? subject.failure.getClass().getSimpleName()
            : String.join(", ", subject.reasons.keySet());
      } else {
        outcome = "rejected, its members fail table by table too";
      }
    }
    return new String[] {outcome, changed, falsePositive, null};
  }

  /** Whether two runs' outcomes are alike: both committed, or both failed with one class. */
  private static boolean sameOutcome(RuntimeException one, RuntimeException other) {
    return one == null ? other == null : other != null && one.getClass() == other.getClass();
  }

  /**
   * One try of {@link #anAdmittedReadSeesTheRowsItRead}: R's read of the table the prefix built,
   * the window run where {@code placement} says (all of it before R's commit, if R writes
   * nothing), on a table that merges manifests of several files if {@code merging} (as {@link
   * #verify}'s). Returns how R's read went (by its rows), what R wrote and where the window ran,
   * whether R read rows, why a read whose rows had not changed was rejected (null if none was),
   * and how the window moved R's ref.
   */
  static String[] verifyRead(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean witness,
      boolean merging,
      List<TableScript.Cmd> prefix,
      Reader r,
      List<TableScript.Cmd> window,
      Placement placement) {
    StringBuilder trace = new StringBuilder(String.format(
        "v%d %s, %s, %s%s%s%nprefix %s%nR %s%nwindow %s, %s%n", formatVersion,
        partitioned ? "partitioned" : "unpartitioned", mode, encoding,
        witness ? "" : ", reads pinned", merging ? ", merging manifests of several files" : "",
        prefix, r, window, placement));
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    Map<String, String> properties = Run.properties(merging);
    properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
    properties.put(LogCatalogProperties.TXN_READ_WITNESS, String.valueOf(witness));
    LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", content(properties, mode));
    catalog.createNamespace(Namespace.of("ns"));
    TableScript.Runner writer =
        new TableScript.Runner(catalog, formatVersion, partitioned, trace).severalFiles(merging);
    TableViews.Lineage lineage = new TableViews.Lineage();
    for (List<TableScript.Cmd> step : TableScript.steps(prefix)) {
      writer.run(step);
      lineage.observe(Run.reader(io).loadTable(TableScript.ID));
    }
    TableScript.Runner racer =
        new TableScript.Runner(
            mode.catalog(io, WAREHOUSE, "c", content(PROPERTIES, mode)), "w", trace)
            .severalFiles(merging);
    TableScript.Runner files = new TableScript.Runner(catalog, "r", trace);

    // R scans T, as the transaction first read it
    org.apache.iceberg.catalog.CatalogTransaction txn = catalog.createTransaction(
        org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SERIALIZABLE);
    org.apache.iceberg.Table t = txn.asCatalog().loadTable(TableScript.ID);
    List<String> others = new ArrayList<>(t.refs().keySet());
    others.remove(org.apache.iceberg.SnapshotRef.MAIN_BRANCH);
    others.sort(String::compareTo);
    String ref = r.ref < 4 || others.isEmpty() ? org.apache.iceberg.SnapshotRef.MAIN_BRANCH
        : others.get(r.ref % others.size());
    org.apache.iceberg.TableScan scan = t.newScan();
    if (!ref.equals(org.apache.iceberg.SnapshotRef.MAIN_BRANCH)) {
      scan = scan.useRef(ref);
    }
    scan = scan.filter(r.filter).caseSensitive(r.caseSensitive);
    try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
        scan.planFiles()) {
      tasks.forEach(task -> { });
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    org.apache.iceberg.Table atRead = Run.reader(io).loadTable(TableScript.ID);
    org.apache.iceberg.Snapshot scanned = t.snapshot(ref);
    org.apache.iceberg.Snapshot there = atRead.snapshot(ref);
    if (!java.util.Objects.equals(scanned == null ? null : scanned.snapshotId(),
        there == null ? null : there.snapshotId())) {
      throw new IllegalStateException("R read " + ref + " at another version than the table's");
    }
    if (!TableViews.schemaRead(atRead, ref).equals("schema " + scan.schema().asStruct())) {
      throw new IllegalStateException("R read " + ref + " with another schema than the view's: "
          + scan.schema().asStruct());
    }
    List<String> read = TableViews.rows(atRead, ref, r.filter, r.caseSensitive, lineage);
    String versionRead = Run.version(io);
    trace.append(String.format("R scans %s (%s) under %s: %s%n", ref,
        scanned == null ? "no snapshot" : "snapshot " + scanned.snapshotId(), r.filter, read));

    Writes writes = r.writes;
    try {
      switch (writes) {
        case OTHER_TABLE:
          org.apache.iceberg.Table u = txn.asCatalog().loadTable(TableScript.OTHER);
          u.newFastAppend().appendFile(files.newFile(u, r.partition)).commit();
          break;
        case SAME_TABLE:
          t.newFastAppend().appendFile(files.newFile(t, r.partition)).commit();
          break;
        default:
      }
    } catch (RuntimeException e) {
      // a file TableScript cannot write in the table's spec (as its runner skips the command)
      if (!TableScript.rejects(e)) {
        throw new AssertionError(
            "R's write threw what no rejection throws: " + e + "\n" + trace, e);
      }
      trace.append("R's write skipped: ").append(e).append('\n');
      writes = Writes.NOTHING;
    }

    List<List<TableScript.Cmd>> steps = TableScript.steps(window);
    int before = writes == Writes.NOTHING || placement == Placement.BEFORE_THE_COMMIT
        ? steps.size() : placement == Placement.BEFORE_THE_WRITE ? 0 : (steps.size() + 1) / 2;
    trace.append("window, before R's commit:\n");
    List<String> moves = new ArrayList<>();
    window(racer, steps.subList(0, before), io, lineage, ref, "before the commit", moves);
    // the table where R takes effect: after the window
    String[] landed = {Run.version(io)};
    List<List<String>> landedRows = new ArrayList<>(List.of(TableViews.rows(
        Run.reader(io).loadTable(TableScript.ID), ref, r.filter, r.caseSensitive, lineage)));
    boolean[] raced = {false};
    io.injectFaults((location, strategy) -> {
      if (!raced[0] && location.equals(CATALOG)) {
        raced[0] = true;
        trace.append("window, just before R's first write:\n");
        window(racer, steps.subList(before, steps.size()), io, lineage, ref, "before the write",
            moves);
        landed[0] = Run.version(io);
        landedRows.set(0, TableViews.rows(
            Run.reader(io).loadTable(TableScript.ID), ref, r.filter, r.caseSensitive, lineage));
      }
      return Fault.NONE;
    });
    Map<String, Long> reasons = catalog.log().counts().conflictReasons();
    RuntimeException failure = null;
    try {
      trace.append("R commits\n");
      txn.commitTransaction();
    } catch (org.apache.iceberg.exceptions.CommitFailedException
        | org.apache.iceberg.exceptions.ValidationException e) {
      failure = e;
    } finally {
      io.injectFaults((location, strategy) -> Fault.NONE);
    }
    List<String> rows = landedRows.get(0);
    trace.append(String.format("R %s; where it took effect, %s under %s: %s%n",
        failure == null ? "committed" : "failed (" + failure + ")", ref, r.filter, rows));

    String outcome;
    String why = null;
    if (landed[0].equals(versionRead)) {
      outcome = failure == null ? "table as read, admitted"
          : "table as read, rejected (false positive)";
    } else if (rows.equals(read)) {
      outcome = failure == null ? "rows as read, admitted"
          : "rows as read, rejected (false positive)";
    } else if (failure != null) {
      outcome = "rows changed, rejected";
    } else {
      List<String> gone = new ArrayList<>(read);
      gone.removeAll(rows);
      List<String> came = new ArrayList<>(rows);
      came.removeAll(read);
      throw new AssertionError(String.format(
          "the catalog admitted R, but the rows it read changed: gone %s, new %s%n%s", gone, came,
          trace));
    }
    if (failure != null && outcome.endsWith("(false positive)")) {
      List<String> grown = new ArrayList<>();
      catalog.log().counts().conflictReasons().forEach((reason, count) -> {
        if (count > reasons.getOrDefault(reason, 0L)) {
          grown.add(reason);
        }
      });
      why = !grown.isEmpty() ? String.join(", ", grown)
          : failure.getMessage().contains("since the transaction read it on ")
              ? "the read, at the commit's read"
              : failure.getMessage().contains("since the transaction read it")
                  ? "a pinned update, at the commit's read"
                  : failure.getMessage().replaceAll("[0-9]{4,}", "#");
    }
    CheckpointRoundTrip.assertEveryWrite(io);
    String placed = before == steps.size() ? "window before the commit"
        : before == 0 ? "window before its write" : "window split";
    return new String[] {outcome,
        (writes == r.writes ? writes : writes + " (" + r.writes + " skipped)") + ", " + placed,
        read.size() == 1 ? "none" : "some", why,
        moves.isEmpty() ? "none" : String.join(", ", new java.util.TreeSet<>(moves))};
  }

  /**
   * Runs {@code steps} of a window, observing each rewrite ({@link TableViews.Lineage}), and adds
   * to {@code moves} how each moved {@code ref}, {@code where} it ran: advanced (to a new
   * snapshot), reset (to one the table had), removed or created; and whether it changed the schema
   * a scan of {@code ref} reads with.
   */
  private static void window(TableScript.Runner racer, List<List<TableScript.Cmd>> steps,
      InMemoryAtomicFileIO io, TableViews.Lineage lineage, String ref, String where,
      List<String> moves) {
    org.apache.iceberg.Table table = Run.reader(io).loadTable(TableScript.ID);
    for (List<TableScript.Cmd> step : steps) {
      org.apache.iceberg.Snapshot was = table.snapshot(ref);
      String schema = TableViews.schemaRead(table, ref);
      java.util.Set<Long> had = new java.util.HashSet<>();
      table.snapshots().forEach(snapshot -> had.add(snapshot.snapshotId()));
      racer.run(step);
      table = Run.reader(io).loadTable(TableScript.ID);
      lineage.observe(table);
      if (!schema.equals(TableViews.schemaRead(table, ref))) {
        moves.add(where + ": schema changed");
      }
      org.apache.iceberg.Snapshot is = table.snapshot(ref);
      if (was == null && is != null) {
        moves.add(where + ": created");
      } else if (was != null && is == null) {
        moves.add(where + ": removed");
      } else if (was != null && was.snapshotId() != is.snapshotId()) {
        moves.add(where + (had.contains(is.snapshotId()) ? ": reset" : ": advanced"));
      }
    }
  }

  private static void check(
      int twin,
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<LocalCatalogMode> writers,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      TableScript.Cmd r) {
    check(twin, encoding, formatVersion, partitioned, mode, pinned, merging, writers, prefix,
        window, List.of(r));
  }

  /** One try ({@code verify} with a {@code twin} drawn), R a step ({@link TableScript#steps}). */
  private static void check(
      int twin,
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<LocalCatalogMode> writers,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      List<TableScript.Cmd> r) {
    check(twin, encoding, formatVersion, partitioned, mode, pinned, merging, writers, prefix,
        window, List.of(), r);
  }

  /**
   * One try ({@code verify} with a {@code twin} drawn), R a step, the window's last step raced by
   * {@code inner}.
   */
  private static void check(
      int twin,
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<LocalCatalogMode> writers,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      List<TableScript.Cmd> inner,
      List<TableScript.Cmd> r) {
    String[] outcome = verifyStep(encoding, formatVersion, partitioned, mode, pinned, merging,
        writers, prefix, window, inner, r, TWINS[twin]);
    Statistics.label("R on a raced table")
        .collect(pinned ? encoding : encoding + ", unpinned", outcome[0]);
    if (outcome[3] != null) {
      Statistics.label("R's record unpaged and paged").collect(outcome[3]);
    }
    if (outcome[4] != null) {
      Statistics.label("the window's last step").collect(outcome[4]);
    }
    if (outcome[5] != null && !outcome[5].equals("nothing removed")) {
      Statistics.label("the window's removals, " + encoding).collect(outcome[5], outcome[0]);
    }
    Statistics.label("R").collect(outcome[1]);
    Statistics.label("manifests").collect(outcome[2]);
    if (!writers.isEmpty()) {
      Statistics.label("the window's writers, " + encoding)
          .collect(writers.stream().map(TestRebaseProperties::storage).toList().toString(),
              outcome[0]);
    }
  }

  /** How a writer in {@code mode} stores a table's metadata. */
  private static String storage(LocalCatalogMode mode) {
    return mode.inlineML ? "inline ML" : mode.inlineTM ? "inline TM" : "pointer";
  }

  /** One try ({@code verify} with {@code pinned}), R's writer pinning what it commits once. */
  static String[] verify(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      TableScript.Cmd r) {
    return verify(encoding, formatVersion, partitioned, mode, true, prefix, window, r);
  }

  /** One try ({@code verify} with {@code merging}), R's manifests never merged. */
  static String[] verify(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      TableScript.Cmd r) {
    return verify(encoding, formatVersion, partitioned, mode, pinned, false, List.of(), prefix,
        window, r);
  }

  /** One try ({@code verify} with {@code twin}), with no paged twin. */
  static String[] verify(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<LocalCatalogMode> writers,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      TableScript.Cmd r) {
    return verify(encoding, formatVersion, partitioned, mode, pinned, merging, writers, prefix,
        window, r, null);
  }

  /**
   * One try: R on the table the prefix built, the window run just before its first write, in the
   * subject, whose writer pins what Iceberg commits once if {@code pinned}, and in the reference.
   * If {@code merging}, the table merges manifests ({@code commit.manifest.min-count-to-merge} 2,
   * so a merging producer rewrites its branch's manifests into one with its own, whose older
   * entries keep their sequence numbers and row ids), and data commands add one to three files
   * ({@link TableScript.Runner#severalFiles}), so a commit that removes one rewrites a manifest
   * that keeps the others. The window's steps commit through writers in the modes {@code
   * writers} names, step by step (the last for the steps after it; R's {@code mode} if none):
   * writers that store a table otherwise than R's (C1 (list-file snapshots stamp nothing)).
   *
   * <p>With a {@code twin} (block and window), the subject never pages, and a twin of it pages its
   * snapshots so: R's record must be admitted alike in both but where paging may tell them apart
   * ({@link #admission}), and the twin must end as its reference does, with the same table.
   *
   * <p>Returns how R's record went in the subject, R's kind (with " failed" if it failed), whether
   * it merged and wrote a manifest of older files, and how it went in the subject and its twin (or
   * null with no twin).
   */
  static String[] verify(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<LocalCatalogMode> writers,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      TableScript.Cmd r,
      int[] twin) {
    return verifyStep(encoding, formatVersion, partitioned, mode, pinned, merging, writers, prefix,
        window, List.of(r), twin);
  }

  /**
   * One try ({@code verify}), R a step: a command, or a table transaction and its members, which
   * commit together ({@link TableScript#steps}); Iceberg's {@code BaseTransaction} retries a
   * conflict by committing its updates again on the table as it is, the reference.
   */
  static String[] verifyStep(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<LocalCatalogMode> writers,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      List<TableScript.Cmd> step,
      int[] twin) {
    return verifyStep(encoding, formatVersion, partitioned, mode, pinned, merging, writers, prefix,
        window, List.of(), step, twin);
  }

  /**
   * One try ({@code verifyStep}) whose window's last step is itself raced: {@code inner} commits,
   * through a writer of its own in R's mode, just before that step's first write, so the step's
   * record lands on a table changed since its writer read it (merged, where its encoding merges
   * it, or retried), and R lands after a record applied on a table it did not read.
   */
  static String[] verifyStep(
      String encoding,
      int formatVersion,
      boolean partitioned,
      LocalCatalogMode mode,
      boolean pinned,
      boolean merging,
      List<LocalCatalogMode> writers,
      List<TableScript.Cmd> prefix,
      List<TableScript.Cmd> window,
      List<TableScript.Cmd> inner,
      List<TableScript.Cmd> step,
      int[] twin) {
    if (TableScript.steps(step).size() != 1) {
      throw new IllegalArgumentException("R is not one step: " + step);
    }
    TableScript.Cmd r = step.get(0);
    ClockSteps clock = new ClockSteps();
    CLOCK.set(clock);
    StringBuilder trace = new StringBuilder(String.format(
        "v%d %s, %s, %s%s%s%s%s%nprefix %s%nwindow %s%s%s%nR %s%n", formatVersion,
        partitioned ? "partitioned" : "unpartitioned", mode, encoding,
        pinned ? "" : ", R's writer leaves commit-once unpinned",
        PROPERTY_MERGE.get() ? ", R's writer changes properties by key" : "",
        merging ? ", merging manifests of several files" : "",
        twin == null ? ""
            : String.format(
                ", unpaged, with a twin paged at block %d, window %d", twin[0], twin[1]),
        prefix, window, writers.isEmpty() ? "" : " by " + writers,
        inner.isEmpty() ? "" : ", its last step raced by " + inner,
        step.size() == 1 ? r : step));
    Map<String, String> form = PROPERTY_MERGE.get()
        ? Map.of(LogCatalogProperties.PROPERTY_MERGE, "true") : Map.of();
    Map<String, String> unpaged = new java.util.HashMap<>(form);
    if (twin != null) {
      unpaged.putAll(paging(0, 0));
    }
    Run subject = Run.of(encoding, mode, formatVersion, partitioned, pinned, merging, writers,
        prefix, window, inner, step, trace, unpaged);
    StringBuilder twinTrace = new StringBuilder();
    Map<String, String> paged0 = new java.util.HashMap<>(form);
    if (twin != null) {
      paged0.putAll(paging(twin[0], twin[1]));
    }
    Run paged = twin == null ? null
        : Run.of(encoding, mode, formatVersion, partitioned, pinned, merging, writers, prefix,
            window, inner, step, twinTrace, paged0);
    Run retried = Run.of(LamportEncoding.NAME, mode, formatVersion, partitioned, true, merging,
        writers, prefix, window, inner, step, new StringBuilder(), Map.of());
    // An expiry merged where it landed: the window, then what R chose on the prefix's table,
    // removed. So too a transaction that comes to an expiry, its other members skipped or none
    // (round p23-r0): the catalog merges it as one
    boolean expiring = r.kind == TableScript.Kind.EXPIRE_SNAPSHOTS
        || (r.kind == TableScript.Kind.TRANSACTION
            && step.stream().anyMatch(c -> c.kind == TableScript.Kind.EXPIRE_SNAPSHOTS));
    Run[] expiry = {null};
    boolean[] chosen = {false};
    java.util.function.Function<Run, Run> referenceOf = run -> {
      if (!expiring || !run.raced || !run.changed || run.conflicts > 0 || run.failure != null) {
        return retried;
      }
      if (!chosen[0]) {
        chosen[0] = true;
        expiry[0] = Run.expiryReference(mode, formatVersion, partitioned, merging, writers, prefix,
            window, inner, step, trace);
      }
      return expiry[0] != null ? expiry[0] : retried;
    };

    String outcome;
    if (!subject.raced) {
      outcome = "R wrote nothing";
    } else if (!subject.changed) {
      outcome = "window left the table as R read it";
    } else if (subject.conflicts == 0 && subject.failure == null) {
      outcome = cancelledCommitOnce(subject, referenceOf.apply(subject))
          ? "admitted on a changed table, its commit-once updates cancelled (no retry commits it)"
          : "admitted on a changed table";
    } else if (subject.conflicts > 0 && subject.failure == null) {
      outcome = "conflict, repaired by the retry (false positive)";
    } else if (subject.conflicts > 0
        && subject.failure instanceof org.apache.iceberg.exceptions.CommitFailedException) {
      // an update Iceberg commits once (a schema, spec or ref change) fails on a changed table
      outcome = "conflict, not retried (" + subject.failure.getClass().getSimpleName() + ")";
    } else if (subject.conflicts > 0) {
      outcome = "conflict, confirmed by the retry ("
          + subject.failure.getClass().getSimpleName() + ")";
    } else {
      outcome = "failed without a conflict (" + subject.failure.getClass().getSimpleName() + ")";
    }

    endsAsItsReference("subject", subject, referenceOf.apply(subject), r, trace.toString());
    CheckpointRoundTrip.assertEveryWrite(subject.io);
    String admission = null;
    if (paged != null) {
      String both = trace + "the paged twin:\n" + twinTrace;
      admission = admission(subject, paged, both);
      endsAsItsReference("paged twin", paged, referenceOf.apply(paged), r, both);
      CheckpointRoundTrip.assertEveryWrite(paged.io);
    }
    return new String[] {outcome, r.kind + (subject.failure == null ? "" : " failed"),
        !merging ? "not merging"
            : subject.keptOlderFiles ? "merging, R wrote a manifest of older files"
                : "merging, R wrote no manifest of older files",
        admission, subject.lastStep, subject.removals};
  }

  /**
   * Whether Iceberg's retry ({@code reference}) failed R only by refusing an update R made on the
   * table it read (a schema or spec update: {@code BaseTransaction}'s "Table metadata refresh is
   * required"), where {@code run}'s writer left what Iceberg commits once unpinned and R's commit
   * changed none of it: a table transaction whose schema or spec updates cancelled (a partition
   * field added back, as a spec the table has, and removed again, as soak main15cim-69f6-s-2's
   * rebase.6 did). Its delta carries what it changed, which replay merges, and nothing it commits
   * once, which replay can tell only from there (SPEC.md, "Conflict Encodings"); a writer that
   * pins refuses it as Iceberg does.
   */
  private static boolean cancelledCommitOnce(Run run, Run reference) {
    return !run.pinned && run.keptCommitOnce
        && reference.failure instanceof org.apache.iceberg.exceptions.CommitFailedException
        && "Table metadata refresh is required".equals(reference.failure.getMessage());
  }

  /**
   * Checks that {@code run} ends as {@code reference} does: what it admitted on a changed table is
   * what Iceberg's retry committed (or, for an expiry, the removal of what it chose), and what it
   * failed the reference fails as; and that the two tables read alike.
   */
  private static void endsAsItsReference(
      String name, Run run, Run reference, TableScript.Cmd r, String trace) {
    holdsInvariants(name, run.view, trace);
    holdsInvariants("reference", reference.view, trace);
    if (run.raced && run.changed && run.conflicts == 0 && run.failure == null
        && reference.failure != null) {
      if (cancelledCommitOnce(run, reference)) {
        return; // no table of Iceberg's to compare with
      }
      throw new AssertionError(String.format(
          "the %s admitted R on a changed table, but %s fails it: %s%n%s", name,
          r.kind == TableScript.Kind.EXPIRE_SNAPSHOTS
              ? "the removal of what it chose, after the window," : "Iceberg's retry",
          reference.failure, trace));
    }
    if ((run.failure == null) != (reference.failure == null)
        || (run.failure != null && run.failure.getClass() != reference.failure.getClass())) {
      throw new AssertionError(String.format(
          "R %s in the %s but %s in the reference%n%s",
          run.failure == null ? "committed" : "failed (" + run.failure + ")", name,
          reference.failure == null ? "committed" : "failed (" + reference.failure + ")", trace));
    }
    List<String> differences = TableViews.differences(
        withoutClockOrder(reference.view), withoutClockOrder(run.view), "reference", name);
    if (!differences.isEmpty() && run.retriedView != null) {
      // R conflicted where it landed, so Iceberg's retry committed it in both runs, each on a list
      // of its own: which delete files that apply to no row it drops depends on how a list groups
      // them, and a merged record (the window's last step) and its retry group them differently
      differences = TableViews.differences(
          withoutClockOrder(reference.retriedView != null ? reference.retriedView.get()
              : reference.view),
          withoutClockOrder(run.retriedView.get()), "reference", name);
    }
    if (!differences.isEmpty()) {
      throw new AssertionError("the " + name + "'s table differs from the reference's:\n  "
          + String.join("\n  ", differences.subList(0, Math.min(4, differences.size())))
          + "\n" + trace);
    }
  }

  /**
   * The wall clock's watch during this thread's try ({@link #verify}): Iceberg stamps snapshots and
   * metadata with it, so whether a table's times run forward ({@link TableViews#order}) is
   * compared only where it did not step back. Runs look at it after each of their steps.
   */
  private static final ThreadLocal<ClockSteps> CLOCK = new ThreadLocal<>();

  /**
   * Whether this thread's tries' subjects (R's writer, and its paged twin) change properties by
   * key ({@link LogCatalogProperties#PROPERTY_MERGE}), not versioned, the default.
   */
  private static final ThreadLocal<Boolean> PROPERTY_MERGE = ThreadLocal.withInitial(() -> false);

  /**
   * Whether this thread's runs hold manifests in their catalogs (INLINE_MANIFESTS.md) where their
   * mode keeps inline manifest lists, whatever the test JVM's switch
   * ({@code fileio.catalog.test.manifest.content}) says: for an example that needs them.
   */
  private static final ThreadLocal<Boolean> MANIFEST_CONTENT = ThreadLocal.withInitial(() -> false);

  /** Runs {@code body} with this thread's runs holding manifests in their catalogs. */
  static void withManifestContent(Runnable body) {
    boolean before = MANIFEST_CONTENT.get();
    MANIFEST_CONTENT.set(true);
    try {
      body.run();
    } finally {
      MANIFEST_CONTENT.set(before);
    }
  }

  /**
   * {@code properties}, with manifests held in the catalog if this thread's runs hold them
   * ({@link #withManifestContent}) and {@code mode} keeps inline manifest lists.
   */
  private static Map<String, String> content(
      Map<String, String> properties, LocalCatalogMode mode) {
    if (!MANIFEST_CONTENT.get() || !mode.inlineML) {
      return properties;
    }
    Map<String, String> with = new java.util.HashMap<>(properties);
    with.put(LogCatalog.INLINE_MANIFEST_CONTENT, "true");
    return with;
  }

  /** Runs {@code body} with this thread's subjects changing properties by key if {@code byKey}. */
  static void withPropertyMerge(boolean byKey, Runnable body) {
    boolean before = PROPERTY_MERGE.get();
    PROPERTY_MERGE.set(byKey);
    try {
      body.run();
    } finally {
      PROPERTY_MERGE.set(before);
    }
  }

  /** Looks at this thread's clock watch, if any: a step since the last look marks it. */
  private static void lookAtClock() {
    ClockSteps clock = CLOCK.get();
    if (clock != null) {
      clock.stepped();
    }
  }

  /**
   * The items of {@link TableViews#logical} that hold of any table, whoever committed it: that
   * snapshots keep the sequence numbers and row ids their parents gave their files, and that
   * manifests say what their entries hold. Comparing two runs misses what both share, so a run
   * that falls back to Iceberg's retry (a record not merged where it lands) and its reference,
   * Iceberg's retry, are each held to them (C36, retry keeps stale manifest seqs).
   */
  private static final List<String> INVARIANTS =
      List.of(TableViews.SEQUENCE_NUMBERS, "row ids", "manifests");

  private static void holdsInvariants(String name, Map<String, String> view, String trace) {
    for (String item : INVARIANTS) {
      String value = view.get(item);
      if (value != null && !value.equals("ok") && !value.equals("none")) {
        throw new AssertionError(String.format("the %s's table breaks an invariant (%s): %s%s%n%s",
            name, item, value,
            name.equals("reference") ? " (only Iceberg's code committed it)" : "", trace));
      }
    }
  }

  /** {@code view} without its order item if the clock stepped during this thread's try. */
  private static Map<String, String> withoutClockOrder(Map<String, String> view) {
    ClockSteps clock = CLOCK.get();
    if (clock == null || !clock.stepped()) {
      return view;
    }
    Map<String, String> without = new java.util.TreeMap<>(view);
    without.remove(TableViews.ORDER);
    return without;
  }

  /**
   * The paging of a subject's twin, block and window ({@link #verify}); none at index 0: every
   * snapshot behind the newest sealed at once (1, 0), and blocks that seal one, two or three
   * commits behind.
   */
  private static final int[][] TWINS = {null, {1, 0}, {1, 1}, {2, 1}, {3, 2}};

  /** Half the tries run a paged twin of the subject. */
  @Provide
  Arbitrary<Integer> twins() {
    return Arbitraries.frequency(
        Tuple.of(4, 0), Tuple.of(1, 1), Tuple.of(1, 2), Tuple.of(1, 3), Tuple.of(1, 4));
  }

  private static Map<String, String> paging(int block, int window) {
    return Map.of(
        LogCatalogProperties.SNAPSHOT_BLOCK, String.valueOf(block),
        LogCatalogProperties.SNAPSHOT_WINDOW, String.valueOf(window));
  }

  /**
   * How R's record went in a subject that never pages and in its paged twin, the same but for
   * paging (SNAPSHOT_PAGING.md, "Testing": admission differs only where it may). The twin may
   * reject a record the subject admits only for a sealed snapshot it needed and did not carry,
   * whose rejection says {@code sealed}: R's writer read the table before the window sealed what R
   * builds on. Each rejection it counted for another reason the subject counted as often, and it
   * admits no record the subject rejects.
   *
   * <p>A merge's refusals compare as one: which one a record meets first depends on its kind, and
   * paging may change that (its full updates are smaller, so a table may stay inline where the
   * subject's moved to a metadata file and went back whole: "merge: pinned" there, a delta's
   * refusal here; round p22-r0), and so does a concern encoding's witness ({@link #byClass}). For
   * the same reason the subject may reject for the kind of its record ({@link #byKind}) where the
   * twin admits, and each such rejection stands for one of the twin's of any class: the subject's
   * encoding never judged a delta there, the twin's may have, on a table paging kept inline (soak
   * p33-s: "merge: a pointer table" there, "whole" here for an append that starts main afresh,
   * which only its base admits; round p42b-r1p: under concern-vector, "whole: a metadata
   * location" there, "concern: snapshot removal" here).
   *
   * <p>Where the twin refused one of the window's own commits as sealed, its writer retried it,
   * where the subject's catalog landed it as sent, so R races another history in the twin, and
   * any of R's rejections there beyond the subject's stands: Iceberg's retry builds its snapshot
   * afresh on the head, which may merge manifests the landing would have kept, a drop a merged
   * record reads (soak main15cim-a3f5-s-3: the window's last step, built on a sealed head a
   * rollback left, refused as sealed and merged on its retry, and R, built on that head too,
   * refused as "ref: dropped manifests" by the encoding, which judges before the sealing check).
   * The twin still admits nothing the subject rejects.
   */
  private static String admission(Run unpaged, Run paged, String trace) {
    if (!unpaged.raced || !unpaged.changed) {
      return "not raced";
    }
    long forTheirKind = unpaged.reasons.entrySet().stream()
        .filter(e -> byKind(e.getKey())).mapToLong(Map.Entry::getValue).sum();
    Map<String, Long> unpagedForTheTable = new java.util.HashMap<>(unpaged.reasons);
    unpagedForTheTable.keySet().removeIf(TestRebaseProperties::byKind);
    Map<String, Long> unpagedByClass = byClass(unpagedForTheTable);
    boolean windowRetried = paged.windowSealed > 0;
    long spare = windowRetried ? Long.MAX_VALUE : forTheirKind;
    for (Map.Entry<String, Long> rejected : byClass(paged.reasons).entrySet()) {
      if (rejected.getKey().startsWith("sealed")) {
        continue;
      }
      long beyond = rejected.getValue() - unpagedByClass.getOrDefault(rejected.getKey(), 0L);
      if (beyond > spare) {
        throw new AssertionError(String.format(
            "the paged twin rejected R's records %d time(s) as \"%s\", the unpaged subject %d,"
                + " with %d more for its record's kind to spare: paging may reject only a record"
                + " that needs a sealed snapshot (rejections: unpaged %s, paged %s)%n%s",
            rejected.getValue(), rejected.getKey(),
            unpagedByClass.getOrDefault(rejected.getKey(), 0L), spare, unpaged.reasons,
            paged.reasons, trace));
      }
      spare -= Math.max(0, beyond);
    }
    if (unpaged.conflicts - forTheirKind > paged.conflicts) {
      throw new AssertionError(String.format(
          "the unpaged subject rejected R's records %d time(s), the paged twin %d: paging admitted"
              + " a record the subject rejects (rejections: unpaged %s, paged %s)%n%s",
          unpaged.conflicts, paged.conflicts, unpaged.reasons, paged.reasons, trace));
    }
    if (paged.conflicts > unpaged.conflicts) {
      String why = windowRetried ? "its window refused as sealed" : "sealed";
      return unpaged.conflicts == 0 ? "admitted unpaged, rejected paged (" + why + ")"
          : "rejected unpaged, rejected more paged (" + why + ")";
    }
    return unpaged.conflicts == 0 ? "admitted alike" : "rejected alike";
  }

  /**
   * Rejections counted by class: a merge's refusals as one, and the reasons of a concern
   * encoding's witness as one ({@link #admission}). Which of them a rejection names first depends
   * on the kinds of the records that landed since its base as much as merges do: a full update or
   * a record on a metadata file stamps every concern, ref and partition, a delta only what it
   * changed, and the witness names the first stamp it reads that moved, concerns before refs,
   * partitions and the window ({@code ConcernEncoding.rejection}). Paging may keep a table inline
   * whose records the subject sent whole (round p27-s: "concern: schema" unpaged, "concern:
   * snapshot removal" paged, for one expiry; soak main6-s-1: "concern: schema" unpaged, "ref:
   * reset (any ref)" paged, for an expiry after a tag's creation).
   */
  private static Map<String, Long> byClass(Map<String, Long> reasons) {
    Map<String, Long> classes = new java.util.TreeMap<>();
    reasons.forEach((reason, count) -> classes.merge(
        reason.startsWith("merge:") ? "merge" : WITNESS.stream().anyMatch(reason::startsWith)
            ? "concern" : reason,
        count, Long::sum));
    return classes;
  }

  /** The reasons a concern encoding's witness gives ({@code ConcernEncoding.rejection}). */
  private static final List<String> WITNESS =
      List.of("concern:", "removal:", "ref:", "partition:", "window:");

  /**
   * Whether {@code reason} rejects a record for its kind or the table's storage, not for what the
   * table holds: one that is no delta (a full update; a metadata location, a pointer table's
   * update), that lands on a pointer table, which only its base admits, or whose manifests' names
   * are under another prefix than the table's, which a table takes only as it returns to inline
   * storage after leaving it (a twin paging kept inline keeps its prefix: soak p37-im-s, where the
   * subject's branch append moved the table to a metadata file and its location change brought it
   * back), or whose parent's inline list such a move since its read dropped, which a return to
   * inline storage does not bring back (soak main2im-s-3, with manifest content: the subject's
   * branch append moved the table to a metadata file and a column rename brought it back, where the
   * twin's smaller update stayed inline). A merging encoding says so as a merge's refusal;
   * concern-vector, which judges such a record whole, as its witness's reason.
   */
  private static boolean byKind(String reason) {
    return BY_KIND.contains(reason);
  }

  private static final Set<String> BY_KIND = Set.of(
      "merge: pinned", "merge: a pointer table",
      "merge: its manifests' names are under another prefix than the table's",
      "merge: its parent has no inline manifest list where it lands",
      "whole: full metadata", "whole: a metadata location", "whole: a pointer table");

  @Provide
  Arbitrary<LocalCatalogMode> modes() {
    return Arbitraries.of(LocalCatalogMode.fileModes());
  }

  /** The conflict encodings a catalog can be created with. */
  @Provide
  Arbitrary<String> encodings() {
    return Arbitraries.of(LocalCatalogMode.ENCODINGS);
  }

  /**
   * The modes whose tables' updates are inline deltas, which can merge, with their manifest lists
   * inline. A manifest list file hides the partition specs of its manifests, which a window may
   * remove (an expiry that cleans up metadata): only an encoding, which stamps spec changes, can
   * tell that it did.
   */
  @Provide
  Arbitrary<LocalCatalogMode> inlineManifestModes() {
    return Arbitraries.of(
        LocalCatalogMode.fileModes().stream().filter(m -> m.inlineML).toList());
  }

  /** The modes whose tables' updates are inline deltas (inline TM or ML), which can merge. */
  @Provide
  Arbitrary<LocalCatalogMode> inlineModes() {
    return Arbitraries.of(
        LocalCatalogMode.fileModes().stream().filter(m -> m.inlineTM || m.inlineML).toList());
  }

  /**
   * Expiries: of all but each branch's last one to three snapshots and every snapshot no ref
   * keeps, mostly with no unused schema or spec removed (which Iceberg retries, a record that
   * removes them having the Lamport witness).
   */
  @Provide
  Arbitrary<TableScript.Cmd> expiries() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    return Combinators.combine(small, small, Arbitraries.integers().between(0, 3))
        .as((a, b, c) -> new TableScript.Cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, a, b,
            c == 0 ? 0 : c * 2 + 1));
  }

  /**
   * Windows of one to three commands that an expiry's witness reads or lets by: data commits, to
   * main or a branch; resets; refs created (on a snapshot the table has) or removed; expiries; any
   * single command.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> expiryWindows() {
    return Arbitraries.frequencyOf(
            Tuple.of(4, TableScript.commands(
                kind -> VALIDATED.contains(kind) || APPEND_LIKE.contains(kind))),
            Tuple.of(2, TableScript.commands(RESETS::contains)),
            Tuple.of(2, TableScript.commands(REF_MOVES::contains)),
            Tuple.of(1, TableScript.commands(kind -> kind == TableScript.Kind.EXPIRE_SNAPSHOTS)),
            Tuple.of(2, TableScript.windowCommands(TestRebaseProperties::single)))
        .withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(3);
  }

  /** Appends, and operations that add data as an append does but validate it. */
  @Provide
  Arbitrary<TableScript.Cmd> appendLike() {
    return TableScript.commands(APPEND_LIKE::contains).withoutEdgeCases();
  }

  /** The encodings that judge validated commits by their checks. */
  @Provide
  Arbitrary<String> validatedEncodings() {
    return Arbitraries.of(PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME);
  }

  /** Operations whose producers' footprints are validated (or blind). */
  @Provide
  Arbitrary<TableScript.Cmd> validated() {
    return TableScript.commands(VALIDATED::contains).withoutEdgeCases();
  }

  /**
   * R and the window it races, with the modes of the window's writers ({@link #verify}; none: R's
   * mode).
   */
  record Race(List<TableScript.Cmd> window, List<LocalCatalogMode> writers, TableScript.Cmd r) {}

  /**
   * Validated commits racing data windows, the window's writer R's mode half the time, else drawn
   * apart from it; a quarter of the time, C1's race ({@link #listFileRaces}).
   */
  @Provide
  Arbitrary<Race> validatedRaces() {
    Arbitrary<Race> own = Combinators.combine(dataWindows(), validated())
        .as((window, r) -> new Race(window, List.of(), r));
    Arbitrary<Race> apart = Combinators.combine(dataWindows(),
            Arbitraries.of(LocalCatalogMode.fileModes()), validated())
        .as((window, writer, r) -> new Race(window, List.of(writer), r));
    return Arbitraries.frequencyOf(
        Tuple.of(2, own), Tuple.of(1, apart), Tuple.of(1, listFileRaces()));
  }

  /**
   * C1's race (C1 (list-file snapshots stamp nothing), Bug 97 (list-file writers stamp no
   * partition)): R, a commit on main in partition p that validates there or adds data there; its
   * window, a data commit on main in p by a writer that does not inline manifest lists (inline TM),
   * whose snapshot has a list file and sends no manifests, then an append to another partition by
   * one that does (inline ML), which gives the branch an inline head list again. A record admitted
   * there must be what Iceberg's retry commits, which sees the first commit's files in p.
   */
  @Provide
  Arbitrary<Race> listFileRaces() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<TableScript.Cmd> rs = Combinators.combine(Arbitraries.of(IN_A_PARTITION), small,
            small, Arbitraries.integers().between(0, 3))
        .as(TableScript.Cmd::new);
    Arbitrary<LocalCatalogMode> listFiles = Arbitraries.of(LocalCatalogMode.fileModes().stream()
        .filter(m -> m.inlineTM && !m.inlineML).toList());
    Arbitrary<LocalCatalogMode> inlineLists = Arbitraries.of(
        LocalCatalogMode.fileModes().stream().filter(m -> m.inlineML).toList());
    return Combinators.combine(rs, Arbitraries.of(IN_A_PARTITION), small, small,
            Arbitraries.integers().between(1, 3),
            Arbitraries.of(TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND), listFiles,
            inlineLists)
        .as((r, kind, a, b, offset, append, tm, ml) -> new Race(
            List.of(new TableScript.Cmd(kind, a, b, r.c),
                new TableScript.Cmd(append, b, a, (r.c + offset) % 4)),
            List.of(tm, ml), r))
        .withoutEdgeCases();
  }

  /**
   * Commits on main whose files, or the rows they validate or remove, are in partition {@code c %
   * 4}.
   */
  private static final List<TableScript.Kind> IN_A_PARTITION =
      List.of(TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND,
          TableScript.Kind.INSERT_ROW_DELTA, TableScript.Kind.EQUALITY_DELETE,
          TableScript.Kind.OVERWRITE_PARTITION, TableScript.Kind.REPLACE_PARTITIONS,
          TableScript.Kind.DELETE_PARTITION, TableScript.Kind.LONG_OVERWRITE,
          TableScript.Kind.REMOVE_ROW_DELTA);

  /** Windows of data commits, half the time, else of any single command. */
  @Provide
  Arbitrary<List<TableScript.Cmd>> dataWindows() {
    return Arbitraries.oneOf(
            TableScript.commands(VALIDATED::contains),
            TableScript.windowCommands(TestRebaseProperties::single))
        .withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(3);
  }

  /**
   * Data commits whose producers' footprints are validated or blind: a delete by name of a file its
   * table lacks is opaque.
   */
  private static final java.util.Set<TableScript.Kind> VALIDATED =
      java.util.EnumSet.of(TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND,
          TableScript.Kind.BRANCH_APPEND, TableScript.Kind.INSERT_ROW_DELTA,
          TableScript.Kind.DELETE_FILE, TableScript.Kind.DELETE_BY_NAME,
          TableScript.Kind.EQUALITY_DELETE,
          TableScript.Kind.POSITION_DELETE, TableScript.Kind.REWRITE_FILES,
          TableScript.Kind.OVERWRITE, TableScript.Kind.REPLACE_PARTITIONS,
          TableScript.Kind.OVERWRITE_PARTITION, TableScript.Kind.MERGE_ROW_DELTA,
          TableScript.Kind.DELETE_PARTITION, TableScript.Kind.LONG_OVERWRITE,
          TableScript.Kind.REMOVE_ROW_DELTA);

  /**
   * Windows of appends, half the time, else of any single command; a time in four, two appends and
   * an expiry ({@link #expiredHistories}).
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> appendWindows() {
    return Arbitraries.frequencyOf(
        Tuple.of(3, Arbitraries.oneOf(
                TableScript.commands(APPEND_LIKE::contains),
                TableScript.windowCommands(TestRebaseProperties::single))
            .withoutEdgeCases()
            .list().ofMinSize(1).ofMaxSize(3)),
        Tuple.of(1, expiredHistories()));
  }

  private static final java.util.Set<TableScript.Kind> APPEND_LIKE =
      java.util.EnumSet.of(TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND,
          TableScript.Kind.BRANCH_APPEND, TableScript.Kind.CHECKPOINT_APPEND,
          TableScript.Kind.INSERT_ROW_DELTA);

  /** The encodings that read a table's concerns apart, which their guards are among. */
  @Provide
  Arbitrary<String> guardedEncodings() {
    return Arbitraries.of(ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME,
        PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME);
  }

  /**
   * Blind, validated and opaque commits; two times in five one whose retry a guard's change can
   * fail: an overwrite that validates from its snapshot's parent, a checkpoint append (which
   * validates that no ancestor committed its checkpoint), or a cherry-pick (of a snapshot an expiry
   * can remove); and one time in five a commit that validates from the snapshot it read, which a
   * rollback of its branch takes out of the branch's history ({@link #validatingFromTheHead}).
   */
  @Provide
  Arbitrary<TableScript.Cmd> guarded() {
    return Arbitraries.frequencyOf(
            Tuple.of(2, TableScript.commands(
                kind -> VALIDATED.contains(kind) || APPEND_LIKE.contains(kind)
                    || OPAQUE.contains(kind))),
            Tuple.of(2, TableScript.commands(
                kind -> kind == TableScript.Kind.LONG_OVERWRITE
                    || kind == TableScript.Kind.CHECKPOINT_APPEND
                    || kind == TableScript.Kind.CHERRY_PICK)),
            Tuple.of(1, validatingFromTheHead()))
        .withoutEdgeCases();
  }

  /**
   * Prefixes that end, a third of the time each, as they are, with a branch fast-forwarded to
   * main's head (which keeps R's parent through an expiry of main's history), or with a staged
   * append and an append to main (a snapshot off main's history, which an expiry removes).
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> guardPrefixes() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<List<TableScript.Cmd>> atTheHead = Combinators.combine(small, small, small, small)
        .as((a, b, c, d) -> List.of(new TableScript.Cmd(TableScript.Kind.CREATE_BRANCH, a, b, c),
            new TableScript.Cmd(TableScript.Kind.FAST_FORWARD, d, b, c * 2 + 1)));
    Arbitrary<List<TableScript.Cmd>> staged = Combinators.combine(small, small, small, small)
        .as((a, b, c, d) -> List.of(new TableScript.Cmd(TableScript.Kind.STAGED_APPEND, a, b, c),
            new TableScript.Cmd(TableScript.Kind.FAST_APPEND, d, b, c + 1)));
    Arbitrary<List<TableScript.Cmd>> ends =
        Arbitraries.oneOf(Arbitraries.just(List.of()), atTheHead, staged);
    return Combinators.combine(prefixes(), ends).as((prefix, end) -> {
      List<TableScript.Cmd> all = new ArrayList<>(prefix);
      all.addAll(end);
      return all;
    });
  }

  /**
   * Windows of a table upgraded to v3: appends, rollbacks (perhaps to a snapshot from before the
   * upgrade, whose manifests have no row ids), and any single command; and, a fifth of them, an
   * append to a branch then a change that adds no snapshot. That is Bug 79's shape: a branch's
   * first v3 commit gives row ids to a manifest the inline lists hold, so its writer writes the
   * table's lists to files, and the next commit returns the table to inline storage without them;
   * an append R built on its parent's inline list then lands where the parent has none and its
   * branch has not moved, which only the merge's check of the parent's list refuses (phase4.sh's
   * noparentlist, which drawn windows alone reached once in about 4,000 tries).
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> upgradeWindows() {
    Arbitrary<List<TableScript.Cmd>> drawn = Arbitraries.frequencyOf(
            Tuple.of(2, TableScript.commands(APPEND_LIKE::contains)),
            Tuple.of(1, TableScript.commands(kind -> kind == TableScript.Kind.ROLLBACK)),
            Tuple.of(1, TableScript.windowCommands(TestRebaseProperties::single)))
        .withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(3);
    Arbitrary<List<TableScript.Cmd>> evictedAndBack = Combinators.combine(
            TableScript.commands(kind -> kind == TableScript.Kind.BRANCH_APPEND),
            TableScript.commands(NO_SNAPSHOT::contains))
        .as(List::of);
    return Arbitraries.frequencyOf(Tuple.of(4, drawn), Tuple.of(1, evictedAndBack))
        .withoutEdgeCases();
  }

  /** Changes that commit no snapshot and move no ref. */
  private static final java.util.Set<TableScript.Kind> NO_SNAPSHOT =
      java.util.EnumSet.of(TableScript.Kind.SET_LOCATION, TableScript.Kind.ADD_COLUMN,
          TableScript.Kind.RENAME_COLUMN, TableScript.Kind.SET_PROPERTY,
          TableScript.Kind.SORT_ORDER);

  /**
   * Samples of {@link #aValidatedCommitRacingRemovalsIsWhatItsRetryWouldCommit}, as prefix, window
   * and R: appends to partition p; a window of removals of p's files, delete files in another
   * partition q, and appends to q (to main or a branch); R on p.
   */
  @Provide
  Arbitrary<List<List<TableScript.Cmd>>> removals() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<Integer> partitions = Arbitraries.integers().between(0, 3);
    return Combinators.combine(partitions, Arbitraries.integers().between(1, 3), small.list()
                .ofMinSize(1).ofMaxSize(3), small.list().ofMinSize(1).ofMaxSize(3), small, small,
            Arbitraries.of(REMOVAL_R))
        .as((p, offset, appends, window, b, j, kind) -> {
          int q = (p + offset) % 4;
          List<TableScript.Cmd> prefix = new ArrayList<>();
          for (int a : appends) {
            prefix.add(new TableScript.Cmd(
                a % 2 == 0 ? TableScript.Kind.FAST_APPEND : TableScript.Kind.MERGE_APPEND, a, b,
                p + 4 * (a % 3)));
          }
          List<TableScript.Cmd> racing = new ArrayList<>();
          for (int w : window) {
            switch (w % 6) {
              case 0:
                racing.add(new TableScript.Cmd(TableScript.Kind.DELETE_PARTITION, w, b, p));
                break;
              case 1:
                racing.add(new TableScript.Cmd(TableScript.Kind.OVERWRITE, w, b, q));
                break;
              case 2:
                racing.add(new TableScript.Cmd(TableScript.Kind.EQUALITY_DELETE, w, b, q));
                break;
              case 3:
                racing.add(new TableScript.Cmd(TableScript.Kind.REMOVE_ROW_DELTA, w, b, q));
                break;
              case 4:
                racing.add(new TableScript.Cmd(TableScript.Kind.FAST_APPEND, w, b, q));
                break;
              default:
                racing.add(new TableScript.Cmd(TableScript.Kind.BRANCH_APPEND, w, b, q));
            }
          }
          TableScript.Cmd r = new TableScript.Cmd(kind, j, b, p + 4 * (j % 3));
          return List.of(prefix, racing, List.of(r));
        })
        .withoutEdgeCases();
  }

  /** Commits on one partition that validate its files exist, or remove them all. */
  private static final List<TableScript.Kind> REMOVAL_R =
      List.of(TableScript.Kind.MERGE_ROW_DELTA, TableScript.Kind.REWRITE_FILES,
          TableScript.Kind.DELETE_PARTITION, TableScript.Kind.OVERWRITE_PARTITION,
          TableScript.Kind.REPLACE_PARTITIONS, TableScript.Kind.REMOVE_ROW_DELTA);

  /** Appends to main, then a branch fast-forwarded to main's head. */
  @Provide
  Arbitrary<List<TableScript.Cmd>> keptHeads() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<List<TableScript.Cmd>> appends = TableScript.commands(
            kind -> kind == TableScript.Kind.FAST_APPEND || kind == TableScript.Kind.MERGE_APPEND)
        .withoutEdgeCases().list().ofMinSize(1).ofMaxSize(4);
    return Combinators.combine(appends, small, small, small, small).as((prefix, a, b, c, d) -> {
      List<TableScript.Cmd> all = new ArrayList<>(prefix);
      all.add(new TableScript.Cmd(TableScript.Kind.CREATE_BRANCH, a, b, c));
      all.add(new TableScript.Cmd(TableScript.Kind.FAST_FORWARD, d, b, c * 2 + 1));
      return all;
    });
  }

  /**
   * Two appends to main, then an expiry of all but each branch's head, or of all but the last
   * three of each (R's parent and the appends), which removes only older snapshots.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> expiredHistories() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<TableScript.Cmd> append = TableScript.commands(
        kind -> kind == TableScript.Kind.FAST_APPEND || kind == TableScript.Kind.MERGE_APPEND);
    // EXPIRE_SNAPSHOTS retains the last b % 3 + 1 of each branch
    Arbitrary<TableScript.Cmd> expiry = Combinators.combine(small, Arbitraries.of(0, 2), small)
        .as((a, b, c) -> new TableScript.Cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, a, b, c * 2 + 1));
    return Combinators.combine(append, append, expiry).as(List::of).withoutEdgeCases();
  }

  /**
   * Commits whose retries validate the history: from the snapshot they read ({@link
   * #validatingFromTheHead}), or, a position delete on a v3 table (its deletion vectors), from the
   * table's first snapshot, none named.
   */
  @Provide
  Arbitrary<TableScript.Cmd> validatingHistory() {
    return Arbitraries.frequencyOf(
            Tuple.of(3, validatingFromTheHead()),
            Tuple.of(1, TableScript.commands(kind -> kind == TableScript.Kind.POSITION_DELETE)))
        .withoutEdgeCases();
  }

  /** Commits whose retries validate the history from the snapshot they read. */
  @Provide
  Arbitrary<TableScript.Cmd> validatingFromTheHead() {
    return TableScript.commands(
            kind -> kind == TableScript.Kind.OVERWRITE_PARTITION
                || kind == TableScript.Kind.MERGE_ROW_DELTA
                || kind == TableScript.Kind.REMOVE_ROW_DELTA
                || kind == TableScript.Kind.INSERT_ROW_DELTA
                || kind == TableScript.Kind.LONG_OVERWRITE)
        .withoutEdgeCases();
  }

  /**
   * Two times in five, windows of the changes the guards read, of data commits, and of expiries
   * that remove all but each branch's head and nothing else (no unused schema or spec), which only
   * the removal of snapshots stamps; two times in five, two data commits and such an expiry, which
   * leaves no history between the head and an older snapshot a ref keeps; and one time in five, a
   * data commit and a rollback of main (to the snapshot it picks, if that is main's ancestor),
   * which only a branch's reset stamps: a retry that validates from the snapshot it read, no longer
   * in main's history, fails.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> guardWindows() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<TableScript.Cmd> headsOnly = Combinators.combine(small, small)
        .as((a, c) -> new TableScript.Cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, a, 0, c * 2 + 1));
    Arbitrary<TableScript.Cmd> data = TableScript.commands(
        kind -> VALIDATED.contains(kind) || APPEND_LIKE.contains(kind));
    Arbitrary<List<TableScript.Cmd>> mixed = Arbitraries.frequencyOf(
            Tuple.of(2, TableScript.commands(GUARDS::contains)),
            Tuple.of(1, headsOnly),
            Tuple.of(2, data))
        .list().ofMinSize(1).ofMaxSize(3);
    Arbitrary<List<TableScript.Cmd>> expiringHistory =
        Combinators.combine(data, data, headsOnly).as(List::of);
    Arbitrary<List<TableScript.Cmd>> rollingBack = Combinators.combine(data, small, small, small)
        .as((d, a, b, c) -> List.of(d, new TableScript.Cmd(TableScript.Kind.ROLLBACK, a, b, c)));
    return Arbitraries.frequencyOf(
            Tuple.of(2, mixed), Tuple.of(2, expiringHistory), Tuple.of(1, rollingBack))
        .withoutEdgeCases();
  }

  /** Producers whose footprint is opaque: they validate their ancestry, or pick a snapshot's. */
  private static final java.util.Set<TableScript.Kind> OPAQUE =
      java.util.EnumSet.of(TableScript.Kind.CHECKPOINT_APPEND, TableScript.Kind.CHERRY_PICK);

  /**
   * The changes that the merging encodings read whatever a record checks (a branch reset,
   * snapshots removed, the table or its specs changed), and a checkpoint committed.
   */
  private static final java.util.Set<TableScript.Kind> GUARDS =
      java.util.EnumSet.of(TableScript.Kind.ROLLBACK, TableScript.Kind.FAST_FORWARD,
          TableScript.Kind.CHERRY_PICK, TableScript.Kind.REMOVE_REF,
          TableScript.Kind.EXPIRE_SNAPSHOTS, TableScript.Kind.SET_LOCATION,
          TableScript.Kind.UPGRADE, TableScript.Kind.ADD_PARTITION_FIELD,
          TableScript.Kind.REMOVE_PARTITION_FIELD, TableScript.Kind.CHECKPOINT_APPEND);

  /**
   * A v2 table's history before its upgrade (appends to main and branches, branches, staged
   * appends), the upgrade, then up to four other commands.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> upgrades() {
    Arbitrary<List<TableScript.Cmd>> before =
        TableScript.commands(BEFORE_UPGRADE::contains).withoutEdgeCases()
            .list().ofMinSize(1).ofMaxSize(4);
    Arbitrary<List<TableScript.Cmd>> after =
        TableScript.commands(kind -> kind != TableScript.Kind.STALE).withoutEdgeCases()
            .list().ofMaxSize(4);
    return Combinators.combine(before, after).as((b, a) -> {
      List<TableScript.Cmd> prefix = new ArrayList<>(b);
      prefix.add(new TableScript.Cmd(TableScript.Kind.UPGRADE, 0, 0, 0));
      prefix.addAll(a);
      return prefix;
    });
  }

  private static final java.util.Set<TableScript.Kind> BEFORE_UPGRADE =
      java.util.EnumSet.of(TableScript.Kind.FAST_APPEND, TableScript.Kind.MERGE_APPEND,
          TableScript.Kind.BRANCH_APPEND, TableScript.Kind.CREATE_BRANCH,
          TableScript.Kind.STAGED_APPEND);

  /** Appends whose retry validates nothing, and so commits on any version of the table. */
  @Provide
  Arbitrary<TableScript.Cmd> appends() {
    return TableScript.commands(
            kind -> kind == TableScript.Kind.FAST_APPEND || kind == TableScript.Kind.MERGE_APPEND
                || kind == TableScript.Kind.BRANCH_APPEND
                || kind == TableScript.Kind.STAGED_APPEND)
        .withoutEdgeCases();
  }

  @Provide
  Arbitrary<List<TableScript.Cmd>> prefixes() {
    return TableScript.commands(kind -> kind != TableScript.Kind.STALE).withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(12);
  }

  /**
   * Prefixes, a fifth of the time none: R is then the first commit of an empty table, and its
   * snapshot has no parent, racing a window that gives main a head. On main that is a reset
   * (TableChange: commit once); on a branch the table lacks the merge starts it from main's head.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> prefixesOrNone() {
    return Arbitraries.frequencyOf(
        Tuple.of(1, Arbitraries.just(List.<TableScript.Cmd>of())), Tuple.of(4, prefixes()));
  }

  @Provide
  Arbitrary<List<TableScript.Cmd>> windows() {
    return TableScript.windowCommands(TestRebaseProperties::single).withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(3);
  }

  @Provide
  Arbitrary<TableScript.Cmd> operations() {
    return TableScript.commands(TestRebaseProperties::single).withoutEdgeCases();
  }

  /**
   * Windows of data commits, or of any single command, whose last step (the one an inner racer
   * races) is not an expiry: an expiry merged onto a changed table removes what it chose on its
   * base, where Iceberg's retry chooses again, so a retry is no reference for it ({@link
   * Run#expiryReference} is R's).
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> mergedWindows() {
    return dataWindows().filter(
        w -> w.get(w.size() - 1).kind != TableScript.Kind.EXPIRE_SNAPSHOTS);
  }

  /** One or two data commits (appends, validated commits): an inner window. */
  @Provide
  Arbitrary<List<TableScript.Cmd>> innerWindows() {
    return TableScript.commands(kind -> VALIDATED.contains(kind) || APPEND_LIKE.contains(kind))
        .withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(2);
  }

  /** R as a step: a validated commit or an append, or a table transaction (a third each). */
  @Provide
  Arbitrary<List<TableScript.Cmd>> dataSteps() {
    return Arbitraries.oneOf(validated().map(List::of), appendLike().map(List::of),
        transactions());
  }

  /**
   * Table transactions of two to four single commands, two thirds of them data commits (appends,
   * validated commits): a TRANSACTION command and its members, one step ({@link
   * TableScript#steps}).
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> transactions() {
    Arbitrary<TableScript.Cmd> member = Arbitraries.frequencyOf(
        Tuple.of(2, TableScript.commands(
            kind -> VALIDATED.contains(kind) || APPEND_LIKE.contains(kind))),
        Tuple.of(1, TableScript.commands(TestRebaseProperties::single)));
    return Combinators.combine(member.list().ofMinSize(2).ofMaxSize(4),
            Arbitraries.integers().between(0, 11))
        .as((members, b) -> {
          List<TableScript.Cmd> step = new ArrayList<>();
          step.add(new TableScript.Cmd(TableScript.Kind.TRANSACTION, members.size() - 2, b, 0));
          step.addAll(members);
          return step;
        })
        .withoutEdgeCases();
  }

  /**
   * Catalog transactions of two to four single commands, two thirds of them data commits,
   * alternating over the two tables: a CATALOG_TXN command and its members, one step,
   * serializable if its {@code b} is even ({@link TableScript.Kind#CATALOG_TXN}). Not expiries,
   * nor what an Iceberg table transaction cannot run ({@link #NOT_IN_TABLE_TRANSACTIONS}), which
   * the reference runs its members as.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> catalogTransactions() {
    java.util.function.Predicate<TableScript.Kind> member =
        kind -> single(kind) && kind != TableScript.Kind.EXPIRE_SNAPSHOTS
            && !NOT_IN_TABLE_TRANSACTIONS.contains(kind);
    return catalogTransactions(Arbitraries.frequencyOf(
        Tuple.of(2, TableScript.commands(kind -> member.test(kind) && APPEND_LIKE.contains(kind))),
        Tuple.of(2, TableScript.commands(kind -> member.test(kind) && VALIDATED.contains(kind))),
        Tuple.of(1, TableScript.commands(member))));
  }

  /** Catalog transactions of {@code commands}, as {@link #catalogTransactions()} draws them. */
  private static Arbitrary<List<TableScript.Cmd>> catalogTransactions(
      Arbitrary<TableScript.Cmd> commands) {
    return Combinators.combine(Arbitraries.frequencyOf(
                Tuple.of(2, commands.list().ofSize(2)),
                Tuple.of(1, commands.list().ofMinSize(3).ofMaxSize(4))),
            Arbitraries.integers().between(0, 11))
        .as((members, b) -> {
          List<TableScript.Cmd> step = new ArrayList<>();
          step.add(new TableScript.Cmd(TableScript.Kind.CATALOG_TXN, members.size() - 2, b, 0));
          step.addAll(members);
          return step;
        })
        .withoutEdgeCases();
  }

  /**
   * The kinds an Iceberg table transaction refuses as they stage ({@code
   * BaseTransaction.TransactionTable}): those that scan the table, and snapshot management. A
   * catalog transaction's table runs them, but the reference of {@link
   * #anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable} could not.
   */
  private static final java.util.Set<TableScript.Kind> NOT_IN_TABLE_TRANSACTIONS =
      java.util.EnumSet.of(TableScript.Kind.REMOVE_ROW_DELTA, TableScript.Kind.MERGE_ROW_DELTA,
          TableScript.Kind.POSITION_DELETE, TableScript.Kind.REWRITE_FILES,
          TableScript.Kind.DELETE_BY_NAME, TableScript.Kind.ROLLBACK,
          TableScript.Kind.FAST_FORWARD, TableScript.Kind.CHERRY_PICK,
          TableScript.Kind.CREATE_BRANCH, TableScript.Kind.CREATE_TAG,
          TableScript.Kind.REMOVE_REF, TableScript.Kind.RETENTION);

  /**
   * The window of one of a catalog transaction's tables: one to three appends half the time, which
   * a merging encoding admits its members past where their checks hold; else a data window
   * ({@link #dataWindows}), or a time in six none.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> txnWindows() {
    return Arbitraries.frequencyOf(
        Tuple.of(1, Arbitraries.just(List.<TableScript.Cmd>of())),
        Tuple.of(3, TableScript.commands(APPEND_LIKE::contains).withoutEdgeCases()
            .list().ofMinSize(1).ofMaxSize(3)),
        Tuple.of(2, dataWindows()));
  }

  /**
   * The prefixes of a catalog transaction's tables, four in five ending with an append, so that
   * main has a head where R reads it: a first commit to an empty main racing a window that gives
   * it one is a reset there, which every encoding commits once.
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> txnPrefixes() {
    return Combinators.combine(prefixes(), Arbitraries.integers().between(0, 4))
        .as((prefix, ends) -> {
          if (ends == 0) {
            return prefix;
          }
          List<TableScript.Cmd> ended = new ArrayList<>(prefix);
          ended.add(new TableScript.Cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0));
          return ended;
        });
  }

  /** A catalog transaction R, the encoding that judges it, and the windows of its two tables. */
  record TxnRace(String encoding, List<TableScript.Cmd> window, List<TableScript.Cmd> otherWindow,
      List<TableScript.Cmd> r) {}

  /**
   * An encoding ({@link #txnEncodings}), the windows of a catalog transaction's tables, and the
   * transaction: each window half the time of the changes the encoding can merge a record past
   * ({@link #mergesPast}), else as {@link #txnWindows}; the transaction's members half the time of
   * the commits it can merge ({@link #mergeable}), else as {@link #catalogTransactions}. So a
   * record lands on a table that moved where its encoding may admit it.
   */
  @Provide
  Arbitrary<TxnRace> txnRaces() {
    return txnEncodings().flatMap(encoding -> {
      Arbitrary<List<TableScript.Cmd>> window = Arbitraries.frequencyOf(
          Tuple.of(1, TableScript.commands(mergesPast(encoding)::contains).withoutEdgeCases()
              .list().ofMinSize(1).ofMaxSize(3)),
          Tuple.of(1, txnWindows()));
      Arbitrary<List<TableScript.Cmd>> r = Arbitraries.frequencyOf(
          Tuple.of(1, catalogTransactions(TableScript.commands(mergeable(encoding)::contains))),
          Tuple.of(1, catalogTransactions()));
      return Combinators.combine(window, window, r)
          .as((one, other, txn) -> new TxnRace(encoding, one, other, txn));
    });
  }

  /**
   * The commits {@code encoding} can merge where their branch moved: under blind-append, blind
   * appends (not an exactly-once sink's, whose ancestry check no encoding reads, nor a staged
   * one, whose parent is its branch's head); under partition-vector and manifest-window, those and
   * the validated commits an Iceberg table transaction runs; and property sets. Under the others,
   * those too: what lands on a branch the window left alone.
   */
  private static java.util.Set<TableScript.Kind> mergeable(String encoding) {
    java.util.Set<TableScript.Kind> kinds = java.util.EnumSet.of(TableScript.Kind.FAST_APPEND,
        TableScript.Kind.MERGE_APPEND, TableScript.Kind.BRANCH_APPEND,
        TableScript.Kind.SET_PROPERTY);
    if (encoding.equals(PartitionVectorEncoding.NAME)
        || encoding.equals(ManifestWindowEncoding.NAME)) {
      VALIDATED.stream().filter(kind -> !NOT_IN_TABLE_TRANSACTIONS.contains(kind)
          && kind != TableScript.Kind.STAGED_APPEND).forEach(kinds::add);
    }
    return kinds;
  }

  /**
   * The changes {@code encoding} tells apart from a record's (SPEC.md, "Conflict Encodings"):
   * under lamport-minus-properties property changes; under concern-vector also statistics,
   * sort-order and location changes, and commits and refs on other branches ({@link
   * TableScript#SEPARABLE} but appends to main); under blind-append also appends, which a blind
   * record merges past; under partition-vector and manifest-window also validated commits, which
   * a validated record's checks may clear. Under lamport, any.
   */
  private static java.util.Set<TableScript.Kind> mergesPast(String encoding) {
    java.util.Set<TableScript.Kind> kinds = java.util.EnumSet.noneOf(TableScript.Kind.class);
    switch (encoding) {
      case LamportEncoding.NAME:
        kinds.addAll(VALIDATED);
        kinds.addAll(TableScript.SEPARABLE);
        return kinds;
      case LamportMinusPropertiesEncoding.NAME:
        kinds.add(TableScript.Kind.SET_PROPERTY);
        kinds.add(TableScript.Kind.REMOVE_PROPERTY);
        return kinds;
      case ConcernVectorEncoding.NAME:
        kinds.addAll(TableScript.SEPARABLE);
        kinds.remove(TableScript.Kind.FAST_APPEND);
        return kinds;
      case BlindAppendEncoding.NAME:
        kinds.addAll(TableScript.SEPARABLE);
        kinds.addAll(APPEND_LIKE);
        return kinds;
      default:
        kinds.addAll(TableScript.SEPARABLE);
        kinds.addAll(APPEND_LIKE);
        kinds.addAll(VALIDATED);
        return kinds;
    }
  }

  /**
   * The modes of a catalog transaction's catalog: inline-ML three times as often as inline-TM,
   * whose manifest list is a file written on its branch's head, so that a data commit merges
   * only where that branch has not moved (errata D12).
   */
  @Provide
  Arbitrary<LocalCatalogMode> txnModes() {
    return Arbitraries.frequencyOf(
        Tuple.of(1, Arbitraries.of(
            LocalCatalogMode.fileModes().stream().filter(m -> m.inlineTM && !m.inlineML).toList())),
        Tuple.of(3, inlineManifestModes()));
  }

  /**
   * The encodings a catalog transaction's record is judged by, the merging ones four times as
   * often as lamport and lamport-minus-properties, which merge nothing but property changes.
   */
  @Provide
  Arbitrary<String> txnEncodings() {
    return Arbitraries.frequencyOf(
        Tuple.of(1, Arbitraries.of(LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME)),
        Tuple.of(4, Arbitraries.of(ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME,
            PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME)));
  }

  /** Whether a serializable transaction's catalog holds its reads by read witness: mostly. */
  @Provide
  Arbitrary<Boolean> readWitnesses() {
    return Arbitraries.of(true, true, true, false).withoutEdgeCases();
  }

  /**
   * Prefixes of single commands, half the time after appends to each partition, a branch and a
   * tag; a third of the time each, they end as they are, with a snapshot staged on main's head
   * (which a cherry-pick fast-forwards main to), or with a branch fast-forwarded to main's head
   * (which an append to it lets main fast-forward to). A transaction or a stale handle's command is
   * left out: a rewrite whose parent an expiry removed in the same commit would hide the rows it
   * kept ({@link TableViews.Lineage}).
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> readPrefixes() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<List<TableScript.Cmd>> any = TableScript.commands(TestRebaseProperties::single)
        .withoutEdgeCases().list().ofMinSize(1).ofMaxSize(12);
    Arbitrary<List<TableScript.Cmd>> seeded = Combinators.combine(small, small,
            TableScript.commands(TestRebaseProperties::single).withoutEdgeCases().list()
                .ofMaxSize(8))
        .as((b, c, rest) -> {
          List<TableScript.Cmd> all = new ArrayList<>();
          for (int p = 0; p < 4; p++) {
            all.add(new TableScript.Cmd(TableScript.Kind.FAST_APPEND, p, b, p));
          }
          all.add(new TableScript.Cmd(TableScript.Kind.CREATE_BRANCH, 0, b, c));
          all.add(new TableScript.Cmd(TableScript.Kind.CREATE_TAG, 0, b, c));
          all.addAll(rest);
          return all;
        });
    Arbitrary<List<TableScript.Cmd>> staged = Combinators.combine(small, small, small)
        .as((a, b, c) -> List.of(new TableScript.Cmd(TableScript.Kind.STAGED_APPEND, a, b, c)));
    Arbitrary<List<TableScript.Cmd>> atTheHead = Combinators.combine(small, small, small, small)
        .as((a, b, c, d) -> List.of(new TableScript.Cmd(TableScript.Kind.CREATE_BRANCH, a, b, c),
            new TableScript.Cmd(TableScript.Kind.FAST_FORWARD, d, b, c * 2 + 1)));
    return Combinators.combine(Arbitraries.oneOf(any, seeded),
            Arbitraries.oneOf(Arbitraries.just(List.<TableScript.Cmd>of()), staged, atTheHead))
        .as((prefix, end) -> {
          List<TableScript.Cmd> all = new ArrayList<>(prefix);
          all.addAll(end);
          return all;
        });
  }

  /**
   * Windows of data commits (to main or a branch, in any partition), of the changes the guards
   * read (resets, a ref's removal, expiries, spec and table changes), of resets (rollbacks,
   * fast-forwards, cherry-picks), of a ref removed or created, of expiries of all but each
   * branch's head, of schema changes (which change what a branch's scan reads, and leave the
   * branch where it was), and of any single command. A sixth of them are a rollback alone: a ref
   * reset with nothing that advances it or changes the schema, which only the reset stamps of a
   * read witness see (calibration set reads' readnoreset needs these, and the rest of the windows
   * rarely make one).
   */
  @Provide
  Arbitrary<List<TableScript.Cmd>> readWindows() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    Arbitrary<TableScript.Cmd> headsOnly = Combinators.combine(small, small)
        .as((a, c) -> new TableScript.Cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, a, 0, c * 2 + 1));
    Arbitrary<List<TableScript.Cmd>> mixed = Arbitraries.frequencyOf(
            Tuple.of(4, TableScript.commands(
                kind -> VALIDATED.contains(kind) || APPEND_LIKE.contains(kind))),
            Tuple.of(2, TableScript.commands(GUARDS::contains)),
            Tuple.of(3, TableScript.commands(RESETS::contains)),
            Tuple.of(1, TableScript.commands(REF_MOVES::contains)),
            Tuple.of(1, headsOnly),
            Tuple.of(1, TableScript.commands(SCHEMA_CHANGES::contains)),
            Tuple.of(3, TableScript.windowCommands(TestRebaseProperties::single)))
        .withoutEdgeCases()
        .list().ofMinSize(1).ofMaxSize(4);
    Arbitrary<List<TableScript.Cmd>> rollback =
        TableScript.commands(kind -> kind == TableScript.Kind.ROLLBACK).withoutEdgeCases()
            .list().ofSize(1);
    return Arbitraries.frequencyOf(Tuple.of(5, mixed), Tuple.of(1, rollback));
  }

  /** Commands that change a table's schema: a column added, dropped, renamed or promoted. */
  private static final java.util.Set<TableScript.Kind> SCHEMA_CHANGES =
      java.util.EnumSet.of(TableScript.Kind.ADD_COLUMN, TableScript.Kind.DELETE_COLUMN,
          TableScript.Kind.RENAME_COLUMN, TableScript.Kind.UPDATE_COLUMN);

  /** Commands that move a ref to a snapshot the table has (or, a cherry-pick, to a new one). */
  private static final java.util.Set<TableScript.Kind> RESETS =
      java.util.EnumSet.of(TableScript.Kind.ROLLBACK, TableScript.Kind.FAST_FORWARD,
          TableScript.Kind.CHERRY_PICK);

  /** Commands that remove or create a ref. */
  private static final java.util.Set<TableScript.Kind> REF_MOVES =
      java.util.EnumSet.of(TableScript.Kind.REMOVE_REF, TableScript.Kind.CREATE_BRANCH,
          TableScript.Kind.CREATE_TAG);

  /**
   * What R reads (a ref, a filter on {@code cat}, case sensitive or not) and what it writes: half
   * the time an append to U, which leaves its read to the read witness where the record lands.
   */
  @Provide
  Arbitrary<Reader> readers() {
    Arbitrary<Writes> writes = Arbitraries.frequency(Tuple.of(1, Writes.NOTHING),
        Tuple.of(2, Writes.OTHER_TABLE), Tuple.of(1, Writes.SAME_TABLE));
    return Arbitraries.of(true, true, true, false).flatMap(caseSensitive -> Combinators.combine(
            Arbitraries.integers().between(0, 7), catFilters(caseSensitive ? "cat" : "CAT"),
            writes, Arbitraries.integers().between(0, 3))
        .as((ref, filter, written, partition) ->
            new Reader(ref, filter, caseSensitive, written, partition)))
        .withoutEdgeCases();
  }

  /**
   * Row filters on the column {@code name} names, {@code cat}: everything, one partition's rows or
   * several's (by value, by a set, by a range, by a bucket or truncation of {@code cat}, which no
   * spec partitions by), or none (a value no row has, null).
   */
  private static Arbitrary<Expression> catFilters(String name) {
    Arbitrary<Integer> value = Arbitraries.integers().between(1, 5);
    return Arbitraries.frequencyOf(
        Tuple.of(2, Arbitraries.just(Expressions.alwaysTrue()).map(Expression.class::cast)),
        Tuple.of(5, value.map(v -> (Expression) Expressions.equal(name, v))),
        Tuple.of(2, Combinators.combine(value, value)
            .as((v, w) -> (Expression) Expressions.in(name, v, w))),
        Tuple.of(1, value.map(v -> (Expression) Expressions.notEqual(name, v))),
        Tuple.of(1, value.map(v -> (Expression) Expressions.lessThan(name, v))),
        Tuple.of(1, value.map(v -> (Expression) Expressions.greaterThanOrEqual(name, v))),
        Tuple.of(2, Arbitraries.integers().between(0, 1)
            .map(b -> (Expression) Expressions.equal(Expressions.<Integer>bucket(name, 2), b))),
        Tuple.of(1, Arbitraries.of(0, 2, 4)
            .map(w -> (Expression) Expressions.equal(Expressions.<Integer>truncate(name, 2), w))),
        Tuple.of(1, Arbitraries.just(Expressions.isNull(name)).map(Expression.class::cast)));
  }

  /**
   * Where the window runs, if R writes: before R's commit reads the catalog (which checks R's
   * read), just before R's record is written (where replay judges its witness or pin), or its
   * first half before the commit and the rest before the write.
   */
  enum Placement {
    BEFORE_THE_COMMIT,
    BEFORE_THE_WRITE,
    SPLIT
  }

  /** Where the window runs: half the time, all of it just before R's record is written. */
  @Provide
  Arbitrary<Placement> placements() {
    return Arbitraries.frequency(Tuple.of(1, Placement.BEFORE_THE_COMMIT),
            Tuple.of(2, Placement.BEFORE_THE_WRITE), Tuple.of(1, Placement.SPLIT))
        .withoutEdgeCases();
  }

  /** What R writes besides its read: nothing, an append to U, or an append to T's main. */
  enum Writes {
    NOTHING,
    OTHER_TABLE,
    SAME_TABLE
  }

  /** R of {@link #anAdmittedReadSeesTheRowsItRead}. */
  static final class Reader {
    final int ref; // main below 4 (or if T has no other ref), else the ref-th of the others
    final Expression filter;
    final boolean caseSensitive;
    final Writes writes;
    final int partition; // of the file R appends

    Reader(int ref, Expression filter, boolean caseSensitive,
        Writes writes, int partition) {
      this.ref = ref;
      this.filter = filter;
      this.caseSensitive = caseSensitive;
      this.writes = writes;
      this.partition = partition;
    }

    @Override
    public String toString() {
      return String.format("scan(ref %d, %s%s), writes %s%s", ref, filter,
          caseSensitive ? "" : ", case insensitive", writes,
          writes == Writes.NOTHING ? "" : " in partition " + partition);
    }
  }

  /** A kind that runs as one command, on a handle of its own. */
  private static boolean single(TableScript.Kind kind) {
    return kind != TableScript.Kind.TRANSACTION && kind != TableScript.Kind.CATALOG_TXN
        && kind != TableScript.Kind.STALE;
  }

  /** One run of a try: the table after R, and how R's commit went. */
  private static final class Run {
    final InMemoryAtomicFileIO io;
    final RuntimeException failure; // what failed R, or null if it committed
    final boolean raced; // whether R wrote to the catalog, so the window ran before its write
    final boolean changed; // whether the window changed the table
    final long conflicts; // how many of R's commits conflicted where they landed
    // their reasons, numbers masked (snapshot ids differ between runs)
    final Map<String, Long> reasons;
    final Map<String, String> view;
    // whether a snapshot R added wrote a manifest that keeps files of earlier commits
    final boolean keptOlderFiles;
    // how the window's last step went, if an inner racer raced it (Run.of), else null
    String lastStep;
    // what the window removed of the snapshots R builds on (Run.of), or null if R wrote nothing
    String removals;
    // how many of the window's commits their catalogs refused as sealed (Run.of)
    long windowSealed;
    // whether R's writer pinned what Iceberg commits once (Run.of)
    boolean pinned;
    // whether R's commit left the table's schemas and specs, and its last ids, as they were just
    // before it (Run.of): none of what Iceberg commits once, if R changed any and back
    boolean keptCommitOnce;
    // if R conflicted where it landed and Iceberg's retry committed it, the table without the
    // delete files that apply to no row in R's snapshots (Run.of), else null
    java.util.function.Supplier<Map<String, String>> retriedView;

    private Run(InMemoryAtomicFileIO io, RuntimeException failure, boolean raced,
        boolean changed, long conflicts, Map<String, Long> reasons, Map<String, String> view,
        boolean keptOlderFiles) {
      this.io = io;
      this.failure = failure;
      this.raced = raced;
      this.changed = changed;
      this.conflicts = conflicts;
      this.reasons = reasons;
      this.view = view;
      this.keptOlderFiles = keptOlderFiles;
    }

    static Run of(String encoding, LocalCatalogMode mode, int formatVersion, boolean partitioned,
        boolean pinned, boolean merging, List<LocalCatalogMode> writers,
        List<TableScript.Cmd> prefix, List<TableScript.Cmd> window, List<TableScript.Cmd> inner,
        List<TableScript.Cmd> r, StringBuilder trace, Map<String, String> paging) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> properties = properties(merging);
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      properties.putAll(paging);
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", content(properties, mode));
      if (!pinned) {
        catalog.leavingCommitOnceUnpinned();
      }
      catalog.createNamespace(Namespace.of("ns"));
      TableScript.Runner writer = new TableScript.Runner(catalog, formatVersion, partitioned,
          trace).severalFiles(merging).naming(WINDOW_NAMES);
      for (List<TableScript.Cmd> step : TableScript.steps(prefix)) {
        writer.run(step);
        lookAtClock();
      }
      writer.refusingNoOpMembers(true); // R's transaction: its retry re-applies every member
      List<List<TableScript.Cmd>> steps = TableScript.steps(window);
      List<TableScript.Runner> racers = racers(io, mode, writers, steps.size(), merging, trace);
      // the inner racer: a catalog of its own, so its commit runs inside another writer's
      TableScript.Runner innerRacer = inner.isEmpty() ? null
          : new TableScript.Runner(
              mode.catalog(io, WAREHOUSE, "c", content(PROPERTIES, mode)), "wi", trace)
              .severalFiles(merging);
      boolean[] innerArmed = {false};
      String[] innerChanged = {null}; // the version before and after the inner racer's steps
      boolean[] raced = {false};
      String[] before = {null};
      String[] after = {null};
      String[] lastStep = {null}; // how the window's last step went, if an inner racer raced it
      long[] windowSealed = {0}; // the window's commits refused as sealed
      // the table just before R's write: its snapshots, which R's commit leaves as they are, and
      // its next row id, from which R's commit gives ids (TableViews.logical)
      TableMetadata[] beforeR = {current(io)};
      // the table as R read it, just before the window
      TableMetadata[] atRead = {null};
      // with an inner racer, the table just after its steps: the window's last step lands there,
      // on a table changed since its writer read it, and gives ids as R does (a retry's merged
      // manifests give its new rows other ids), so the view compares from there
      TableMetadata[] beforeMerged = {null};
      List<String> results = new ArrayList<>();
      io.injectFaults((location, strategy) -> {
        if (innerArmed[0] && location.equals(CATALOG)) {
          innerArmed[0] = false;
          trace.append("inner window, just before the last step's first write:\n");
          innerChanged[0] = version(io);
          for (List<TableScript.Cmd> step : TableScript.steps(inner)) {
            readTheTable(innerRacer);
            long sealedBefore = sealed(innerRacer.catalog());
            results.add("inner " + (innerRacer.run(step) == null ? "ok" : "rejected"));
            windowSealed[0] += sealed(innerRacer.catalog()) - sealedBefore;
            lookAtClock();
          }
          innerChanged[0] = innerChanged[0].equals(version(io)) ? "unchanged" : "changed";
          beforeMerged[0] = current(io);
          trace.append("the window's last step goes on:\n");
        } else if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          trace.append("window, just before R's first write:\n");
          before[0] = version(io);
          atRead[0] = current(io);
          for (int i = 0; i < steps.size(); i++) {
            readTheTable(racers.get(i));
            innerArmed[0] = innerRacer != null && i == steps.size() - 1;
            org.apache.iceberg.catalog.Catalog racing = racers.get(i).catalog();
            long conflicted = racing instanceof LogCatalog logCatalog
                ? logCatalog.log().counts().conflicts() : 0;
            long sealedBefore = sealed(racing);
            RuntimeException failed = racers.get(i).run(steps.get(i));
            windowSealed[0] += sealed(racing) - sealedBefore;
            results.add(failed == null ? "ok" : "rejected");
            if (innerArmed[0]) {
              lastStep[0] = "the inner racer did not run (the last step wrote nothing)";
            } else if (innerRacer != null && i == steps.size() - 1) {
              conflicted = racing instanceof LogCatalog logCatalog
                  ? logCatalog.log().counts().conflicts() - conflicted : 0;
              lastStep[0] = "unchanged".equals(innerChanged[0])
                  ? "the inner racer left the table as it was"
                  : failed != null ? "the last step failed"
                      : conflicted > 0 ? "the last step conflicted, then committed"
                          : "the last step merged";
            }
            innerArmed[0] = false;
            lookAtClock();
          }
          after[0] = version(io);
          beforeR[0] = current(io);
        }
        return Fault.NONE;
      });
      long conflicts = catalog.log().counts().conflicts();
      Map<String, Long> reasonsBefore = reasons(catalog);
      RuntimeException failure;
      try {
        trace.append("R:\n");
        failure = writer.run(r);
        lookAtClock();
      } finally {
        io.injectFaults((location, strategy) -> Fault.NONE);
      }
      conflicts = catalog.log().counts().conflicts() - conflicts;
      Map<String, Long> reasons = new java.util.TreeMap<>();
      reasons(catalog).forEach((reason, count) -> {
        long more = count - reasonsBefore.getOrDefault(reason, 0L);
        if (more > 0) {
          reasons.put(reason, more);
        }
      });
      trace.append(String.format("R %s after %d conflicts %s; window %s%n",
          failure == null ? "committed" : "failed", conflicts, reasons, results));
      TableMetadata compared = beforeMerged[0] != null ? beforeMerged[0] : beforeR[0];
      Run run = new Run(io, failure, raced[0], raced[0] && !before[0].equals(after[0]), conflicts,
          reasons,
          TableViews.logical(reader(io).loadTable(TableScript.ID), ids(compared),
              compared.nextRowId()),
          keptOlderFiles(io, beforeR[0]));
      run.lastStep = innerRacer == null ? null
          : lastStep[0] != null ? lastStep[0] : "R wrote nothing, so no window ran";
      run.removals = atRead[0] == null ? null : removals(atRead[0], beforeR[0]);
      run.windowSealed = windowSealed[0];
      run.pinned = pinned;
      run.keptCommitOnce = commitOnceState(beforeR[0]).equals(commitOnceState(current(io)));
      if (conflicts > 0 && failure == null) {
        java.util.Set<Long> rs = new java.util.HashSet<>(ids(current(io)));
        rs.removeAll(ids(beforeR[0]));
        List<Map<String, String>> once = new ArrayList<>();
        run.retriedView = () -> {
          if (once.isEmpty()) {
            once.add(TableViews.logical(reader(io).loadTable(TableScript.ID), ids(compared),
                compared.nextRowId(), rs));
          }
          return once.get(0);
        };
      }
      return run;
    }

    /**
     * What the window removed, from {@code read} (the table R read) to {@code landing} (where R's
     * record lands), of what a merged record builds on: main's head where R read it (R's parent,
     * but for a commit to another branch, which this does not tell apart), and the snapshots the
     * window added.
     */
    private static String removals(TableMetadata read, TableMetadata landing) {
      java.util.Set<Long> had = ids(read);
      if (landing.snapshots().stream().map(org.apache.iceberg.Snapshot::snapshotId)
          .collect(java.util.stream.Collectors.toSet()).containsAll(had)) {
        return "nothing removed";
      }
      if (read.currentSnapshot() != null
          && landing.snapshot(read.currentSnapshot().snapshotId()) == null) {
        return "main's head as R read it removed";
      }
      long added = landing.lastSequenceNumber() - read.lastSequenceNumber();
      long kept = landing.snapshots().stream()
          .filter(s -> s.sequenceNumber() > read.lastSequenceNumber()).count();
      return kept < added ? "a snapshot added since R's base removed"
          : "only older snapshots removed, main's head as R read it kept";
    }

    /**
     * What of {@code metadata} Iceberg commits once: its schemas and specs by id, the current
     * schema and default spec, and the last column and partition ids.
     */
    private static List<Object> commitOnceState(TableMetadata metadata) {
      return List.of(
          metadata.schemas().stream().map(org.apache.iceberg.Schema::schemaId)
              .collect(java.util.stream.Collectors.toList()),
          metadata.currentSchemaId(),
          metadata.specs().stream().map(org.apache.iceberg.PartitionSpec::specId)
              .collect(java.util.stream.Collectors.toList()),
          metadata.defaultSpecId(), metadata.lastColumnId(), metadata.lastAssignedPartitionId());
    }

    /** The ids of the snapshots {@code metadata} holds: those a view compares exactly. */
    private static java.util.Set<Long> ids(TableMetadata metadata) {
      java.util.Set<Long> ids = new java.util.HashSet<>();
      metadata.snapshots().forEach(s -> ids.add(s.snapshotId()));
      return ids;
    }

    /** How many commits {@code catalog} sent were refused as sealed, if it is a log catalog. */
    private static long sealed(org.apache.iceberg.catalog.Catalog catalog) {
      return catalog instanceof LogCatalog logCatalog
          ? reasons(logCatalog).entrySet().stream()
              .filter(e -> e.getKey().startsWith("sealed")).mapToLong(Map.Entry::getValue).sum()
          : 0;
    }

    /** The conflicts {@code catalog} counted by reason, numbers masked. */
    private static Map<String, Long> reasons(LogCatalog catalog) {
      Map<String, Long> reasons = new java.util.TreeMap<>();
      catalog.log().counts().conflictReasons().forEach((reason, count) ->
          reasons.merge(reason.replaceAll("[0-9]+", "#"), count, Long::sum));
      return reasons;
    }

    /**
     * The runners of a window's {@code steps}, step by step: each through a catalog in the mode
     * {@code writers} names for it (the last for the steps after it; {@code mode} if none), one
     * per mode, adding files apart from the others'.
     */
    /**
     * Has {@code runner}'s catalog read the table before the runner's step, as a writer about to
     * commit would find it. An inline catalog serves a stale handle the manifests of the version
     * it loaded only while the newest state the catalog read still reaches them (Bug 163 (stale
     * handle served expired content), INLINE_MANIFESTS.md MD1): from its pool, or from the page of
     * a sealed block, which another writer's expiry may have deleted. A window's writers and the
     * inner racer have catalogs of their own, which read nothing between steps, so a stale handle's
     * read of what another's expiry removed was served by an unpaged run and failed in its paged
     * twin (soak main15cim-s-2, rebase.7). Read first, every run serves it alike, as the
     * differential's arms do.
     */
    private static void readTheTable(TableScript.Runner runner) {
      try {
        runner.catalog().loadTable(TableScript.ID);
      } catch (org.apache.iceberg.exceptions.NoSuchTableException gone) {
        // nothing to read
      }
    }

    private static List<TableScript.Runner> racers(InMemoryAtomicFileIO io, LocalCatalogMode mode,
        List<LocalCatalogMode> writers, int steps, boolean merging, StringBuilder trace) {
      Map<LocalCatalogMode, TableScript.Runner> byMode = new java.util.LinkedHashMap<>();
      List<TableScript.Runner> racers = new ArrayList<>();
      for (int i = 0; i < steps; i++) {
        LocalCatalogMode writer =
            writers.isEmpty() ? mode : writers.get(Math.min(i, writers.size() - 1));
        TableScript.Runner racer = byMode.get(writer);
        if (racer == null) {
          racer = new TableScript.Runner(
              writer.catalog(io, WAREHOUSE, "c", content(PROPERTIES, writer)),
              byMode.isEmpty() ? "w" : "w" + byMode.size(), trace).severalFiles(merging);
          byMode.put(writer, racer);
        }
        racers.add(racer);
      }
      return racers;
    }

    /**
     * The properties of a run's first catalog, which creates the tables: tables that merge their
     * manifests, if {@code merging}.
     */
    private static Map<String, String> properties(boolean merging) {
      Map<String, String> properties = new java.util.HashMap<>(PROPERTIES);
      if (merging) {
        properties.put(
            CatalogProperties.TABLE_DEFAULT_PREFIX + TableProperties.MANIFEST_MIN_MERGE_COUNT,
            "2");
      }
      return properties;
    }

    /**
     * Whether a snapshot the table has now, and not {@code before}, wrote a manifest that keeps
     * files of earlier commits (a merged one, or one it rewrote to remove files).
     */
    private static boolean keptOlderFiles(InMemoryAtomicFileIO io, TableMetadata before) {
      java.util.Set<Long> had = new java.util.HashSet<>();
      before.snapshots().forEach(s -> had.add(s.snapshotId()));
      org.apache.iceberg.Table table = reader(io).loadTable(TableScript.ID);
      for (org.apache.iceberg.Snapshot s : table.snapshots()) {
        if (had.contains(s.snapshotId())) {
          continue;
        }
        for (org.apache.iceberg.ManifestFile m : s.allManifests(table.io())) {
          if (java.util.Objects.equals(m.snapshotId(), s.snapshotId()) && m.hasExistingFiles()) {
            return true;
          }
        }
      }
      return false;
    }

    /**
     * The reference for an expiry merged onto a changed table: the prefix and the window, run
     * serially, then a removal of exactly the snapshots R removes when it runs right after the
     * prefix (matched by sequence number, which the prefix numbers alike in every run), by
     * Iceberg's builder, as R's record removes them where it lands. Fails where a ref names one
     * of them, as applying Iceberg's remove-snapshots update does (C22's fix; the builder's
     * removeSnapshots would drop the ref with it).
     */
    static Run expiryReference(LocalCatalogMode mode, int formatVersion, boolean partitioned,
        boolean merging, List<LocalCatalogMode> writers, List<TableScript.Cmd> prefix,
        List<TableScript.Cmd> window, List<TableScript.Cmd> inner, List<TableScript.Cmd> rStep,
        StringBuilder trace) {
      // What R chooses on the prefix's table: null if R adds a snapshot there (a transaction
      // whose other members commit), which is no expiry
      InMemoryAtomicFileIO scratch = new InMemoryAtomicFileIO();
      LogCatalog chooser =
          mode.catalog(scratch, WAREHOUSE, "c", content(properties(merging), mode));
      chooser.createNamespace(Namespace.of("ns"));
      TableScript.Runner chooses = new TableScript.Runner(chooser, formatVersion, partitioned,
          new StringBuilder()).severalFiles(merging).naming(WINDOW_NAMES);
      for (List<TableScript.Cmd> step : TableScript.steps(prefix)) {
        chooses.run(step);
      }
      java.util.Set<Long> removed = sequenceNumbers(current(scratch));
      chooses.refusingNoOpMembers(true); // as R's writer runs R
      chooses.run(rStep);
      java.util.Set<Long> after = sequenceNumbers(current(scratch));
      if (!removed.containsAll(after)) {
        return null;
      }
      removed.removeAll(after);

      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> properties = properties(merging);
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, LamportEncoding.NAME);
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", content(properties, mode));
      catalog.createNamespace(Namespace.of("ns"));
      TableScript.Runner writer = new TableScript.Runner(catalog, formatVersion, partitioned,
          new StringBuilder()).severalFiles(merging).naming(WINDOW_NAMES);
      for (List<TableScript.Cmd> step : TableScript.steps(prefix)) {
        writer.run(step);
        lookAtClock();
      }
      List<List<TableScript.Cmd>> steps = TableScript.steps(window);
      List<TableScript.Runner> racers =
          racers(io, mode, writers, steps.size(), merging, new StringBuilder());
      // the inner racer made where the subject makes it (Run.of), before the window: its handle
      // is the prefix's table, whatever the window's earlier steps changed (round p27-s, rebase.3)
      TableScript.Runner innerRacer = inner.isEmpty() ? null
          : new TableScript.Runner(mode.catalog(io, WAREHOUSE, "c", content(PROPERTIES, mode)),
              "wi", new StringBuilder()).severalFiles(merging);
      // and run where the subject runs it: just before the window's last step first writes the
      // catalog, so a last step that writes nothing (it failed as it staged) runs without it, and
      // one that writes lands on the table it changed, where an update Iceberg commits once fails
      // (round p42-r0p, rebase.4 and rebase.8)
      boolean[] innerArmed = {false};
      TableMetadata[] afterInner = {null};
      io.injectFaults((location, strategy) -> {
        if (innerArmed[0] && location.equals(CATALOG)) {
          innerArmed[0] = false;
          for (List<TableScript.Cmd> step : TableScript.steps(inner)) {
            readTheTable(innerRacer);
            innerRacer.run(step);
            lookAtClock();
          }
          afterInner[0] = current(io);
        }
        return Fault.NONE;
      });
      for (int i = 0; i < steps.size(); i++) {
        readTheTable(racers.get(i));
        innerArmed[0] = innerRacer != null && i == steps.size() - 1;
        racers.get(i).run(steps.get(i));
        innerArmed[0] = false;
        lookAtClock();
      }
      TableMetadata beforeR = current(io);
      org.apache.iceberg.TableOperations ops =
          ((HasTableOperations) catalog.loadTable(TableScript.ID)).operations();
      TableMetadata base = ops.refresh();
      List<Long> ids = new ArrayList<>();
      base.snapshots().forEach(s -> {
        if (removed.contains(s.sequenceNumber())) {
          ids.add(s.snapshotId());
        }
      });
      trace.append(String.format(
          "expiry reference: R chose the snapshots of sequence numbers %s; after the window, %s%n",
          new java.util.TreeSet<>(removed), ids.isEmpty() ? "none is left" : "removes " + ids));
      RuntimeException failure = null;
      for (Map.Entry<String, org.apache.iceberg.SnapshotRef> ref : base.refs().entrySet()) {
        if (failure == null && ids.contains(ref.getValue().snapshotId())) {
          failure = new IllegalStateException(String.format(
              "ref %s names snapshot %s, which R chose", ref.getKey(),
              ref.getValue().snapshotId()));
        }
      }
      try {
        if (failure == null && !ids.isEmpty()) {
          ops.commit(base, TableMetadata.buildFrom(base).removeSnapshots(ids).build());
        }
      } catch (RuntimeException e) {
        failure = e;
      }
      TableMetadata compared = afterInner[0] != null ? afterInner[0] : beforeR;
      return new Run(io, failure, true, true, 0, Map.of(),
          TableViews.logical(reader(io).loadTable(TableScript.ID), ids(compared),
              compared.nextRowId()), false);
    }

    private static java.util.Set<Long> sequenceNumbers(TableMetadata metadata) {
      java.util.Set<Long> numbers = new java.util.HashSet<>();
      metadata.snapshots().forEach(s -> numbers.add(s.sequenceNumber()));
      return numbers;
    }

    /** The table's metadata location as a fresh reader finds it: another after any commit. */
    private static String version(InMemoryAtomicFileIO io) {
      return current(io).metadataFileLocation();
    }

    /** The table as a fresh reader finds it. */
    private static TableMetadata current(InMemoryAtomicFileIO io) {
      return ((HasTableOperations) reader(io).loadTable(TableScript.ID)).operations().current();
    }

    private static LogCatalog reader(InMemoryAtomicFileIO io) {
      return LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of());
    }
  }

  /**
   * One run of {@link #anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable}'s try: both
   * tables after R, and how R's record went.
   */
  private static final class TxnRun {
    /** R's tables: the first, which its first member changes, and the other. */
    static final List<org.apache.iceberg.catalog.TableIdentifier> TABLES =
        List.of(TableScript.ID, TableScript.OTHER);
    final RuntimeException failure; // what failed R, or null if it committed
    final boolean raced; // whether R wrote to the catalog, so the windows ran before its write
    final List<String> changed; // the names of the tables the windows changed
    final boolean touched; // whether a table changed after the windows: R's record applied
    // the reasons of R's conflicts, numbers masked
    final Map<String, Long> reasons;
    final List<Map<String, String>> views; // each table's, in TABLES' order

    private TxnRun(RuntimeException failure, boolean raced, List<String> changed,
        boolean touched, Map<String, Long> reasons, List<Map<String, String>> views) {
      this.failure = failure;
      this.raced = raced;
      this.changed = changed;
      this.touched = touched;
      this.reasons = reasons;
      this.views = views;
    }

    /**
     * The prefixes, then R, the windows run just before its first write to the catalog, the
     * first table's then the other's, under {@code encoding}; R as its tables' table
     * transactions if {@code tables} (the reference).
     */
    static TxnRun of(String encoding, LocalCatalogMode mode, int formatVersion,
        boolean partitioned, boolean pinned, boolean merging, List<TableScript.Cmd> prefix,
        List<TableScript.Cmd> otherPrefix, List<TableScript.Cmd> window,
        List<TableScript.Cmd> otherWindow, List<TableScript.Cmd> r, boolean tables,
        StringBuilder trace, Map<String, String> form) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> properties = Run.properties(merging);
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      properties.putAll(form);
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", content(properties, mode));
      if (!pinned) {
        catalog.leavingCommitOnceUnpinned();
      }
      catalog.createNamespace(Namespace.of("ns"));
      List<String> names = new ArrayList<>(WINDOW_NAMES);
      names.addAll(OTHER_WINDOW_NAMES);
      TableScript.Runner writer = new TableScript.Runner(catalog, formatVersion, partitioned,
          trace).severalFiles(merging).naming(names);
      for (List<TableScript.Cmd> step : TableScript.steps(prefix)) {
        writer.run(step);
        lookAtClock();
      }
      TableScript.Runner otherWriter =
          new TableScript.Runner(catalog, "o", trace, TableScript.OTHER).severalFiles(merging)
              .naming(names);
      for (List<TableScript.Cmd> step : TableScript.steps(otherPrefix)) {
        otherWriter.run(step);
        lookAtClock();
      }
      writer.refusingNoOpMembers(true).refusingSkippedMembers(true).asTableTransactions(tables);
      LogCatalog racing = mode.catalog(io, WAREHOUSE, "c", content(PROPERTIES, mode));
      List<TableScript.Runner> racers = List.of(
          new TableScript.Runner(racing, "w", trace).severalFiles(merging),
          new TableScript.Runner(racing, "wo", trace, TableScript.OTHER).severalFiles(merging));
      List<List<List<TableScript.Cmd>>> windows =
          List.of(TableScript.steps(window), TableScript.steps(otherWindow));
      boolean[] raced = {false};
      List<String> changed = new ArrayList<>();
      List<String> results = new ArrayList<>();
      // each table just before R's record is written: where the windows left it
      TableMetadata[] beforeR = {current(io, TABLES.get(0)), current(io, TABLES.get(1))};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          trace.append("windows, just before R's first write:\n");
          for (int t = 0; t < TABLES.size(); t++) {
            String was = beforeR[t].metadataFileLocation();
            for (List<TableScript.Cmd> step : windows.get(t)) {
              results.add(racers.get(t).run(step) == null ? "ok" : "rejected");
              lookAtClock();
            }
            beforeR[t] = current(io, TABLES.get(t));
            if (!was.equals(beforeR[t].metadataFileLocation())) {
              changed.add(TABLES.get(t).toString());
            }
          }
        }
        return Fault.NONE;
      });
      long conflicts = catalog.log().counts().conflicts();
      Map<String, Long> reasonsBefore = Run.reasons(catalog);
      RuntimeException failure;
      try {
        trace.append("R:\n");
        failure = writer.run(r);
        lookAtClock();
      } finally {
        io.injectFaults((location, strategy) -> Fault.NONE);
      }
      conflicts = catalog.log().counts().conflicts() - conflicts;
      Map<String, Long> reasons = new java.util.TreeMap<>();
      Run.reasons(catalog).forEach((reason, count) -> {
        long more = count - reasonsBefore.getOrDefault(reason, 0L);
        if (more > 0) {
          reasons.put(reason, more);
        }
      });
      trace.append(String.format("R %s after %d conflicts %s; windows %s%n",
          failure == null ? "committed" : "failed", conflicts, reasons, results));
      boolean touched = false;
      List<Map<String, String>> views = new ArrayList<>();
      for (int t = 0; t < TABLES.size(); t++) {
        TableMetadata now = current(io, TABLES.get(t));
        touched |= !now.metadataFileLocation().equals(beforeR[t].metadataFileLocation());
        views.add(TableViews.logical(Run.reader(io).loadTable(TABLES.get(t)),
            Run.ids(beforeR[t]), beforeR[t].nextRowId()));
      }
      return new TxnRun(failure, raced[0], changed, touched, reasons, views);
    }

    /** Table {@code id} as a fresh reader finds it. */
    private static TableMetadata current(InMemoryAtomicFileIO io,
        org.apache.iceberg.catalog.TableIdentifier id) {
      return ((HasTableOperations) Run.reader(io).loadTable(id)).operations().current();
    }
  }
}
