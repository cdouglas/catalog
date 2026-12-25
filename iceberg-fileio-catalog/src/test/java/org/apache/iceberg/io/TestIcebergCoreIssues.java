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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Canaries for the Iceberg core bugs this project's fuzzers and reviews found, the C-issues of
 * docs/ICEBERG_ISSUES.md: one test each, on Iceberg's own InMemoryCatalog, that asserts the bug is
 * absent (those in Iceberg's Flink module have theirs in the Flink integration tests). Upstream fixed C1, and the fork's core-fixes branch fixes the others, so every test
 * passes against the fork. A test that fails means its bug is back: a rebase dropped the fork's
 * fix, or a release changed the behavior. Before dropping a core-fixes commit that upstream seems
 * to have merged, check that its test here still passes. Each test asserts only that the bug is
 * absent, not the fork's way of fixing it, so a different upstream fix passes too. The fuzzers do
 * not reach some of these reliably (C3, C6). The tests need only iceberg-core, so they also run in
 * Iceberg's own test tree.
 */
class TestIcebergCoreIssues {

  private static final String BACK = "Iceberg issue %s is back: see docs/ICEBERG_ISSUES.md";
  private static final TableIdentifier ID = TableIdentifier.of("ns", "t");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  /**
   * C1. A delete whose commit merges manifests must not give an existing data file a new
   * first_row_id. Fixed upstream by apache/iceberg#16263, in 1.11.0.
   */
  @Test
  void aDeleteThatMergesManifestsKeepsRowIds() {
    Table table =
        catalog()
            .buildTable(ID, SCHEMA)
            .withProperty(TableProperties.FORMAT_VERSION, "3")
            .withProperty(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
            .create();
    table.newFastAppend().appendFile(file("f5")).commit();
    table.newFastAppend().appendFile(file("f6")).commit();
    table.rewriteManifests().clusterBy(file -> "all").commit(); // one manifest of f5 and f6
    table.newFastAppend().appendFile(file("f8")).commit();
    table.newFastAppend().appendFile(file("f10")).commit();
    assertThat(rowIds(table)).containsEntry(path("f6"), 1L);

    table.newDelete().deleteFile(path("f5")).commit(); // merges the three manifests

    assertThat(rowIds(table).get(path("f6"))).as(BACK, "C1").isEqualTo(1L);
  }

  /**
   * C2. A commit that retries after another commit gave row ids to a manifest it carries must keep
   * them: SnapshotProducer, the manifest filter and merge managers and BaseRewriteManifests reused
   * copies of such a manifest from an earlier attempt, without first_row_id.
   */
  @Test
  void aRetriedCommitKeepsAManifestsRowIds() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("f0")).commit();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();

    AppendFiles append = catalog.loadTable(ID).newFastAppend().appendFile(file("f1"));
    append.apply(); // the first attempt, while f0's manifest has no row ids
    catalog.loadTable(ID).newDelete().deleteFile(path("missing")).commit();
    assertThat(rowIds(catalog.loadTable(ID))).containsEntry(path("f0"), 0L);
    append.commit(); // retries on the new base

    assertThat(rowIds(catalog.loadTable(ID)).get(path("f0"))).as(BACK, "C2").isEqualTo(0L);
  }

  /**
   * C3. A replace transaction must not bring back a snapshot expired since it began, whose
   * manifest list the expiry deleted (BaseTransaction.commitReplaceTransaction).
   */
  @Test
  void aReplaceDoesNotBringBackASnapshotExpiredSinceItStarted() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    long first = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(file("b")).commit();

    Transaction replace = catalog.buildTable(ID, SCHEMA).replaceTransaction();
    replace.newFastAppend().appendFile(file("c")).commit();
    catalog.loadTable(ID).expireSnapshots().expireSnapshotId(first).commit();
    replace.commitTransaction();

    assertThat(catalog.loadTable(ID).snapshot(first)).as(BACK, "C3").isNull();
  }

  /** Commits through a handle loaded before another writer added a partition spec. */
  enum StaleOp {
    DELETE_BY_PATH,
    OVERWRITE_BY_FILTER,
    REPLACE_PARTITIONS,
    REWRITE_MANIFESTS
  }

  /**
   * C4. A commit through a handle loaded before another writer added a partition spec must not
   * fail on a manifest in the new spec: MergingSnapshotProducer's filter managers and
   * BaseRewriteManifests kept the specs of the handle's metadata.
   */
  @ParameterizedTest
  @EnumSource(StaleOp.class)
  void aStaleHandleCommitsOnAManifestInANewerSpec(StaleOp op) {
    InMemoryCatalog catalog = catalog();
    Table stale = catalog.createTable(ID, SCHEMA);
    stale.refresh(); // else its first use refreshes it, after the other writer's changes
    Table other = catalog.loadTable(ID);
    other.updateSpec().addField("id").commit();
    other.newFastAppend().appendFile(file(other.spec(), "a")).commit();

    assertThatCode(
            () -> {
              switch (op) {
                case DELETE_BY_PATH:
                  stale.newDelete().deleteFile(path("a")).commit();
                  break;
                case OVERWRITE_BY_FILTER:
                  stale
                      .newOverwrite()
                      .overwriteByRowFilter(Expressions.equal("id", 1))
                      .addFile(file("b"))
                      .commit();
                  break;
                case REPLACE_PARTITIONS:
                  stale.newReplacePartitions().addFile(file("b")).commit();
                  break;
                case REWRITE_MANIFESTS:
                  stale.rewriteManifests().clusterBy(file -> "all").commit();
                  break;
              }
            })
        .as(BACK, "C4")
        .doesNotThrowAnyException();
  }

  /**
   * C5. Rewriting the manifests of a table without a current snapshot must not fail, whether the
   * table never had one or a replace left it with none after the rewrite began.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRewriteOfManifestsRunsOnATableWithoutASnapshot(boolean replacedSince) {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    if (replacedSince) {
      table.newFastAppend().appendFile(file("a")).commit();
    }
    org.apache.iceberg.RewriteManifests rewrite =
        table.rewriteManifests().clusterBy(file -> "all");
    if (replacedSince) {
      catalog.buildTable(ID, SCHEMA).replaceTransaction().commitTransaction();
    }

    assertThatCode(rewrite::commit).as(BACK, "C5").doesNotThrowAnyException();
  }

  /**
   * C6. Cherry-picking a snapshot again once its earlier pick has expired must not add its data
   * files a second time: once one of them has a deletion vector, the table could not be planned.
   */
  @Test
  void aCherryPickRepeatedAfterAnExpiryIsRefused() {
    Table table =
        catalog().buildTable(ID, SCHEMA).withProperty(TableProperties.FORMAT_VERSION, "3").create();
    table.newFastAppend().appendFile(file("x")).commit();
    DataFile staged = file("d");
    table.newFastAppend().appendFile(staged).stageOnly().commit();
    long stagedId = Iterables.getLast(table.snapshots()).snapshotId();
    table.newFastAppend().appendFile(file("y")).commit();
    table.manageSnapshots().cherrypick(stagedId).commit();
    long picked = table.currentSnapshot().snapshotId();
    table.newRowDelta().addDeletes(dv(table, staged)).commit();
    table.newFastAppend().appendFile(file("z")).commit();
    table.expireSnapshots().expireSnapshotId(picked).commit();

    assertThatThrownBy(() -> table.manageSnapshots().cherrypick(stagedId).commit())
        .as(BACK, "C6")
        .isInstanceOf(ValidationException.class);
    assertThat(rowIds(table)) // plans
        .as(BACK, "C6")
        .containsOnlyKeys(path("x"), path("d"), path("y"), path("z"));
  }

  /**
   * C7. The all_* metadata tables must report the row ids of a data file in a manifest carried
   * across a v3 upgrade: BaseAllMetadataTableScan kept whichever copy of a manifest it read first,
   * and the lists from before the upgrade have no first_row_id.
   */
  @Test
  void allDataFilesHasTheRowIdsOfAFileCarriedAcrossAnUpgrade() {
    Table table = catalog().createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("f0")).commit();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();
    table.newFastAppend().appendFile(file("f1")).commit();
    assertThat(firstRowIds(table, MetadataTableType.FILES)).containsEntry(path("f0"), 1L);

    assertThat(firstRowIds(table, MetadataTableType.ALL_DATA_FILES))
        .as(BACK, "C7")
        .containsEntry(path("f0"), 1L);
  }

  /**
   * C8. A commit must not add a data file that a live deletion vector names: a DV committed for a
   * file not live where it commits (a row delta that does not validate its referenced files)
   * would be older than the file once a commit added it, and the table could not be planned.
   */
  @Test
  void aDataFileADeletionVectorNamesIsNotAddedAgain() {
    Table table =
        catalog().buildTable(ID, SCHEMA).withProperty(TableProperties.FORMAT_VERSION, "3").create();
    table.newFastAppend().appendFile(file("x")).commit();
    DataFile staged = file("d");
    table.newFastAppend().appendFile(staged).stageOnly().commit();
    long stagedId = Iterables.getLast(table.snapshots()).snapshotId();
    table.newRowDelta().addDeletes(dv(table, staged)).commit(); // d is not live on main

    assertThatThrownBy(() -> table.manageSnapshots().cherrypick(stagedId).commit())
        .as(BACK, "C8")
        .isInstanceOf(ValidationException.class);
    assertThat(rowIds(table)).as(BACK, "C8").containsOnlyKeys(path("x")); // plans
  }

  /**
   * C9. A create-or-replace transaction that began without its table must not replace a table
   * another writer created since with the one it built: the replacement had the transaction's new
   * UUID and none of the created table's history (BaseTransaction.commitReplaceTransaction).
   */
  @Test
  void aCreateOrReplaceKeepsATableCreatedSinceItBegan() {
    InMemoryCatalog catalog = catalog();
    Transaction createOrReplace = catalog.buildTable(ID, SCHEMA).createOrReplaceTransaction();
    createOrReplace.newFastAppend().appendFile(file("a")).commit();
    Table created = catalog.createTable(ID, SCHEMA);
    created.newFastAppend().appendFile(file("b")).commit();
    long appended = created.currentSnapshot().snapshotId();

    try {
      createOrReplace.commitTransaction();
    } catch (AlreadyExistsException e) {
      // failing, as a create does, keeps the created table too
    }

    Table table = catalog.loadTable(ID);
    assertThat(table.uuid()).as(BACK, "C9").isEqualTo(created.uuid());
    assertThat(table.snapshot(appended)).as(BACK, "C9").isNotNull();
  }

  /**
   * C10. An expiry whose commit retries after a conflict must work out what to remove on the
   * metadata it retries on: RemoveSnapshots kept the snapshots its earlier attempt removed, and
   * failed when another writer had expired them since (or tagged one).
   */
  @Test
  void anExpiryRetriesAfterAConcurrentExpiry() throws InterruptedException {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    table.newFastAppend().appendFile(file("b")).commit();
    table.newFastAppend().appendFile(file("c")).commit();
    long current = table.currentSnapshot().snapshotId();
    Thread.sleep(2);
    long now = System.currentTimeMillis();

    boolean[] raced = {false};
    Table racing = racing(table, () -> {
      raced[0] = true; // another writer expires the same snapshots first
      catalog.loadTable(ID).expireSnapshots().expireOlderThan(now).retainLast(1).commit();
    });

    assertThatCode(() -> racing.expireSnapshots().expireOlderThan(now).retainLast(1).commit())
        .as(BACK, "C10")
        .doesNotThrowAnyException();
    assertThat(raced[0]).isTrue();
    assertThat(catalog.loadTable(ID).snapshots())
        .extracting(org.apache.iceberg.Snapshot::snapshotId)
        .containsExactly(current);
  }

  /**
   * C11. An append must not commit files of a partition spec another writer removed since they were
   * added, by an expiry that cleans expired metadata: the append failed with a NullPointerException
   * or, when the spec went between its attempts, committed a manifest of it that no scan could read.
   */
  @Test
  void anAppendNeverCommitsFilesOfARemovedSpec() {
    InMemoryCatalog catalog = catalog();
    TableIdentifier before = TableIdentifier.of("ns", "before");
    AppendFiles append = catalog.createTable(before, SCHEMA).newFastAppend().appendFile(file("a"));
    removeUnpartitionedSpec(catalog, before);

    assertThat(catchThrowable(append::commit))
        .as(BACK, "C11")
        .isNotInstanceOf(NullPointerException.class);

    TableIdentifier between = TableIdentifier.of("ns", "between");
    Table racing =
        racing(catalog.createTable(between, SCHEMA), () -> removeUnpartitionedSpec(catalog, between));
    catchThrowable(() -> racing.newFastAppend().appendFile(file("b")).commit());

    Table table = catalog.loadTable(between);
    assertThat(table.specs()).doesNotContainKey(0);
    for (org.apache.iceberg.Snapshot snapshot : table.snapshots()) {
      assertThat(snapshot.allManifests(table.io()))
          .extracting(ManifestFile::partitionSpecId)
          .as(BACK, "C11")
          .allMatch(table.specs()::containsKey);
    }
  }

  /**
   * C12. An expiry must follow the GC and retention settings of the metadata it commits on:
   * RemoveSnapshots read them when it was created, so it deleted files after another writer
   * disabled GC, and expired snapshots that retention raised since keeps.
   */
  @Test
  void anExpiryFollowsSettingsChangedSinceItWasCreated() throws InterruptedException {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    table.newFastAppend().appendFile(file("b")).commit();
    Thread.sleep(2);
    long now = System.currentTimeMillis();

    List<String> deleted = new ArrayList<>();
    ExpireSnapshots expire = table.expireSnapshots().expireOlderThan(now).deleteWith(deleted::add);
    catalog.loadTable(ID).updateProperties().set(TableProperties.GC_ENABLED, "false").commit();
    catchThrowable(expire::commit);
    assertThat(deleted).as(BACK, "C12").isEmpty();

    catalog.loadTable(ID).updateProperties().set(TableProperties.GC_ENABLED, "true").commit();
    ExpireSnapshots retaining = catalog.loadTable(ID).expireSnapshots().expireOlderThan(now);
    catalog.loadTable(ID).updateProperties().set(TableProperties.MIN_SNAPSHOTS_TO_KEEP, "2")
        .commit();
    retaining.commit();
    assertThat(catalog.loadTable(ID).snapshots()).as(BACK, "C12").hasSize(2);
  }

  /**
   * C13. An expiry that committed must not report a failure because its cleanup of the expired
   * files failed: RemoveSnapshots let a failure to read the table back after the commit escape
   * commit(), and a failure to load the snapshots of a table read back lazily.
   */
  @Test
  void anExpiryThatCommittedDoesNotFailOnItsCleanup() throws InterruptedException {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    table.newFastAppend().appendFile(file("b")).commit();
    Thread.sleep(2);
    long now = System.currentTimeMillis();

    boolean[] committed = {false};
    Table failingRefresh = new BaseTable(new Forwarding(table) {
      @Override
      public void commit(TableMetadata base, TableMetadata metadata) {
        super.commit(base, metadata);
        committed[0] = true;
      }

      @Override
      public TableMetadata refresh() {
        if (committed[0]) {
          throw new UncheckedIOException(new IOException("injected: refresh failed"));
        }
        return super.refresh();
      }
    }, table.name());

    Throwable failure = catchThrowable(() -> failingRefresh.expireSnapshots()
        .expireOlderThan(now).commit());
    assertThat(committed[0]).isTrue();
    assertThat(failure).as(BACK, "C13").isNull();

    // Nor because the snapshots it reads back cannot be read: a table loaded lazily, as REST's
    // refs mode loads one (and FileIOCatalog one that pages its history), reads the snapshots its
    // refs do not name only when asked, which the cleanup does after the commit (p19-r0, a page
    // the cleanup read was lost)
    InMemoryCatalog lazyCatalog = catalog();
    Table lazy = lazyCatalog.createTable(ID, SCHEMA);
    lazy.newFastAppend().appendFile(file("a")).commit();
    lazy.newFastAppend().appendFile(file("b")).commit();
    Thread.sleep(2);
    long later = System.currentTimeMillis();
    boolean[] landed = {false};
    Table failingLoad = new BaseTable(new Forwarding(lazy) {
      @Override
      public void commit(TableMetadata base, TableMetadata metadata) {
        super.commit(base, metadata);
        landed[0] = true;
      }

      @Override
      public TableMetadata refresh() {
        TableMetadata loaded = super.refresh();
        if (!landed[0]) {
          return loaded;
        }
        TableMetadata refs = TableMetadata.buildFrom(loaded)
            .withMetadataLocation(loaded.metadataFileLocation())
            .suppressHistoricalSnapshots()
            .build();
        return TableMetadata.buildFrom(refs)
            .withMetadataLocation(refs.metadataFileLocation())
            .setPreviousFileLocation(null)
            .setSnapshotsSupplier(() -> {
              throw new UncheckedIOException(new IOException("injected: snapshots unavailable"));
            })
            .discardChanges()
            .build();
      }
    }, lazy.name());
    Throwable lazyFailure = catchThrowable(() -> failingLoad.expireSnapshots()
        .expireOlderThan(later).commit());
    assertThat(landed[0]).isTrue();
    assertThat(lazyFailure).as(BACK, "C13").isNull();
  }

  /**
   * C14. A cherry-pick of a snapshot that another writer expired after the pick was set up must
   * fail cleanly: CherryPickOperation kept the snapshot it looked up then, and failed with a
   * NullPointerException on the refreshed table that no longer had it.
   */
  @Test
  void aCherryPickOfASnapshotExpiredSincePickedFailsCleanly() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    table.newFastAppend().appendFile(file("b")).stageOnly().commit();
    long staged = Iterables.getOnlyElement(Iterables.filter(table.snapshots(),
        s -> s.snapshotId() != table.currentSnapshot().snapshotId())).snapshotId();
    org.apache.iceberg.ManageSnapshots pick = table.manageSnapshots().cherrypick(staged);

    catalog.loadTable(ID).expireSnapshots().expireSnapshotId(staged).commit();

    assertThat(catchThrowable(pick::commit))
        .as(BACK, "C14")
        .isNotInstanceOf(NullPointerException.class);
  }

  /**
   * C15. An expiry in a transaction must not delete the files of the snapshots it removes before
   * the transaction commits: a retry after another writer tagged one of them kept the snapshot,
   * whose manifest list was gone.
   */
  @Test
  void aTransactionsExpiryDeletesFilesOnlyOnceItCommits() throws InterruptedException {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    long tagged = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(file("b")).commit();
    Thread.sleep(2);
    long now = System.currentTimeMillis();
    Transaction txn = table.newTransaction();
    txn.expireSnapshots().expireOlderThan(now).retainLast(1).commit();

    catalog.loadTable(ID).manageSnapshots().createTag("tag", tagged).commit();
    txn.commitTransaction();

    Table reloaded = catalog.loadTable(ID);
    assertThat(reloaded.snapshot(tagged)).isNotNull();
    assertThat(catchThrowable(() -> reloaded.snapshot(tagged).allManifests(reloaded.io())))
        .as(BACK, "C15")
        .isNull();
  }

  /**
   * C16. A rollback must not move main forward past another writer's rollback to an older
   * snapshot: rollbackTo checked that its target was an ancestor only when it was called.
   */
  @Test
  void aRollbackDoesNotUndoAConcurrentRollbackPastIt() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    long first = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(file("b")).commit();
    long second = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(file("c")).commit();
    org.apache.iceberg.ManageSnapshots rollback = table.manageSnapshots().rollbackTo(second);

    catalog.loadTable(ID).manageSnapshots().rollbackTo(first).commit();
    catchThrowable(rollback::commit);

    assertThat(catalog.loadTable(ID).currentSnapshot().snapshotId())
        .as(BACK, "C16")
        .isEqualTo(first);
  }

  /**
   * C17. A location update must retry on the table as it is after another writer's commit:
   * SetLocation refreshed once, before its retries, and committed on that metadata each time.
   */
  @Test
  void aLocationUpdateRetriesOnARefreshedTable() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    Table racing =
        racing(table, () -> catalog.loadTable(ID).updateProperties().set("k", "v").commit());

    assertThatCode(() -> racing.updateLocation().setLocation(table.location() + "-moved").commit())
        .as(BACK, "C17")
        .doesNotThrowAnyException();
  }

  /**
   * C18. A replace of partitions whose spec another writer removed must fail cleanly: it looked the
   * spec up before C11's check, and failed with a NullPointerException.
   */
  @Test
  void aReplaceOfPartitionsOfARemovedSpecFailsCleanly() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    org.apache.iceberg.ReplacePartitions replace =
        table.newReplacePartitions().addFile(file("a"));

    removeUnpartitionedSpec(catalog, ID);

    assertThat(catchThrowable(replace::commit))
        .as(BACK, "C18")
        .isNotInstanceOf(NullPointerException.class);
  }

  /**
   * C11's follow-up. A deletion vector of a spec another writer removed must fail its commit
   * cleanly: C26's check of concurrent deletion vectors looked its spec up before C11's check, and
   * failed with a NullPointerException. A replace leaves the old spec unused, so the history
   * checks pass.
   */
  @Test
  void aDeletionVectorOfARemovedSpecFailsCleanly() {
    InMemoryCatalog catalog = catalog();
    Table table =
        catalog.buildTable(ID, SCHEMA).withProperty(TableProperties.FORMAT_VERSION, "3").create();
    DataFile a = file("a");
    table.newFastAppend().appendFile(a).commit();
    org.apache.iceberg.RowDelta delta = table.newRowDelta().addDeletes(dv(table, a, "dv"));

    Table other = catalog.loadTable(ID);
    other.updateSpec().addField("id").commit();
    catalog.buildTable(ID, SCHEMA).withPartitionSpec(other.spec()).replaceTransaction()
        .commitTransaction();
    other.refresh();
    other.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredMetadata(true).commit();
    other.newFastAppend().appendFile(file(other.spec(), "b")).commit();
    assertThat(other.specs()).doesNotContainKey(a.specId());

    assertThat(catchThrowable(delta::commit))
        .as(BACK, "C11")
        .isNotInstanceOf(NullPointerException.class);
  }

  /**
   * C19. A sort order replaced after another writer renamed its column must not fail with a
   * NullPointerException: the metadata builder looked the column up by its old name.
   */
  @Test
  void aSortOrderReplacedAfterARenameDoesNotFail() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    org.apache.iceberg.ReplaceSortOrder order = table.replaceSortOrder().asc("id");

    catalog.loadTable(ID).updateSchema().renameColumn("id", "key").commit();

    Throwable failure = catchThrowable(order::commit);
    assertThat(failure instanceof NullPointerException).as(BACK, "C19").isFalse();
  }

  /**
   * C20. A row delta whose starting snapshot another writer expired must fail with a validation
   * failure, not an IllegalArgumentException as for a bad argument.
   */
  @Test
  void aRowDeltaFromAnExpiredSnapshotFailsValidation() {
    InMemoryCatalog catalog = catalog();
    Table table =
        catalog.buildTable(ID, SCHEMA).withProperty(TableProperties.FORMAT_VERSION, "2").create();
    table.newFastAppend().appendFile(file("a")).commit();
    long read = table.currentSnapshot().snapshotId();
    org.apache.iceberg.RowDelta delta =
        table
            .newRowDelta()
            .addRows(file("b"))
            .validateFromSnapshot(read)
            .validateNoConflictingDataFiles();

    Table other = catalog.loadTable(ID);
    other.newFastAppend().appendFile(file("c")).commit();
    other.expireSnapshots().expireSnapshotId(read).commit();

    assertThat(catchThrowable(delta::commit))
        .as(BACK, "C20")
        .isInstanceOf(ValidationException.class);
  }

  /**
   * C21. Updates applied to a table's newer metadata, as a REST server applies them, must not lose
   * a commit to a branch they rename, nor remove a spec that a commit to main since uses: the
   * requirements derived for a ref removal named nothing, and those for a spec removal skipped
   * main.
   */
  @Test
  void removalsAppliedToNewerMetadataRequireTheirRefs() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    long first = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("b", first).commit();
    TableMetadata base = ((HasTableOperations) table).operations().current();
    TableMetadata renamed =
        TableMetadata.buildFrom(base)
            .removeRef("b")
            .setRef("c", org.apache.iceberg.SnapshotRef.branchBuilder(first).build())
            .build();

    Table other = catalog.loadTable(ID);
    other.newFastAppend().appendFile(file("b")).toBranch("b").commit();
    long branchCommit = other.refs().get("b").snapshotId();
    catchThrowable(() -> applyAsRestServer(catalog, base, renamed.changes()));

    assertThat(catalog.loadTable(ID).refs().values())
        .as(BACK, "C21")
        .extracting(org.apache.iceberg.SnapshotRef::snapshotId)
        .contains(branchCommit);

    // a spec removal, computed before the table's first commit, which adds a file of the spec
    TableIdentifier id = TableIdentifier.of("ns", "specs");
    Table specs = catalog.createTable(id, SCHEMA);
    specs.updateSpec().addField("id").commit();
    TableMetadata unpartitioned = ((HasTableOperations) specs).operations().current();
    catalog.loadTable(id).newFastAppend().appendFile(file("c")).commit();
    catchThrowable(
        () ->
            applyAsRestServer(
                catalog,
                id,
                unpartitioned,
                List.of(new org.apache.iceberg.MetadataUpdate.RemovePartitionSpecs(Set.of(0)))));

    assertThat(catalog.loadTable(id).specs()).as(BACK, "C21").containsKey(0);
  }

  /**
   * C22. A snapshot removal applied to a table's newer metadata, as a REST server applies an
   * expiry's updates, must not drop a ref another writer set on the snapshot since: removing a
   * snapshot removed the refs that point to it.
   */
  @Test
  void aRemovalAppliedToNewerMetadataKeepsAConcurrentTag() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    long expired = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(file("b")).commit();
    TableMetadata base = ((HasTableOperations) table).operations().current();

    catalog.loadTable(ID).manageSnapshots().createTag("tag", expired).commit();
    catchThrowable(
        () ->
            applyAsRestServer(
                catalog,
                base,
                List.of(new org.apache.iceberg.MetadataUpdate.RemoveSnapshots(Set.of(expired)))));

    Table reloaded = catalog.loadTable(ID);
    assertThat(reloaded.refs()).as(BACK, "C22").containsKey("tag");
    assertThat(reloaded.snapshot(expired)).as(BACK, "C22").isNotNull();
  }

  /**
   * C23. A replace transaction must not drop what another writer committed since it began: it
   * committed the replacement it built then, putting another branch back where it was and dropping
   * the other writer's snapshot.
   */
  @Test
  void aReplaceKeepsWhatOtherWritersCommittedSinceItBegan() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.newFastAppend().appendFile(file("a")).commit();
    long first = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("b", first).commit();
    Transaction replace = catalog.buildTable(ID, SCHEMA).replaceTransaction();
    replace.newFastAppend().appendFile(file("c")).commit();

    Table other = catalog.loadTable(ID);
    other.newFastAppend().appendFile(file("b")).toBranch("b").commit();
    long branchCommit = other.refs().get("b").snapshotId();
    catchThrowable(replace::commitTransaction);

    Table after = catalog.loadTable(ID);
    assertThat(after.snapshot(branchCommit)).as(BACK, "C23").isNotNull();
    assertThat(after.refs().get("b").snapshotId()).as(BACK, "C23").isEqualTo(branchCommit);
  }

  /**
   * C24. A delete of a v3 table's data file, retried after another writer merged the delete
   * manifests, must remove the file's deletion vector: the retry skipped the merged manifest.
   */
  @Test
  void aRemovedDataFilesDeletionVectorIsRemovedOnRetry() throws IOException {
    InMemoryCatalog catalog = catalog();
    Table table =
        catalog
            .buildTable(ID, SCHEMA)
            .withProperty(TableProperties.FORMAT_VERSION, "3")
            .withProperty(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
            .create();
    DataFile a = file("a");
    table.newFastAppend().appendFile(a).commit();
    table.newFastAppend().appendFile(file("b")).commit();
    table.newRowDelta().addDeletes(dv(table, a)).commit();
    DeleteFile equality =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofEqualityDeletes(1)
            .withPath(path("eq"))
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();

    racing(table, () -> catalog.loadTable(ID).newRowDelta().addDeletes(equality).commit())
        .newDelete()
        .deleteFile(a.location())
        .commit();

    Table after = catalog.loadTable(ID);
    List<String> referenced = new ArrayList<>();
    for (ManifestFile manifest : after.currentSnapshot().deleteManifests(after.io())) {
      try (org.apache.iceberg.ManifestReader<DeleteFile> reader =
          org.apache.iceberg.ManifestFiles.readDeleteManifest(manifest, after.io(), after.specs())) {
        reader.forEach(file -> referenced.add(String.valueOf(file.referencedDataFile())));
      }
    }
    assertThat(referenced).as(BACK, "C24").doesNotContain(a.location());
  }

  /**
   * C25. A rewrite that keeps an older data sequence number for its new files must keep the delete
   * files after that number, which still apply to them: the delete age-off took its minimum over
   * the kept data manifests only.
   */
  @Test
  void aRewriteWithAnOlderSequenceNumberKeepsTheDeletesItNeeds() throws IOException {
    InMemoryCatalog catalog = catalog();
    Table table =
        catalog.buildTable(ID, SCHEMA).withProperty(TableProperties.FORMAT_VERSION, "2").create();
    DataFile f = file("f");
    table.newFastAppend().appendFile(f).commit();
    long start = table.currentSnapshot().sequenceNumber(); // a compaction reads f
    DeleteFile equality =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofEqualityDeletes(1)
            .withPath(path("eq"))
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();
    table.newRowDelta().addDeletes(equality).commit();
    table.newFastAppend().appendFile(file("k")).commit(); // no live data file older than the delete

    table.newRewrite().dataSequenceNumber(start).deleteFile(f).addFile(file("g")).commit();

    List<String> deletesOfG = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = catalog.loadTable(ID).newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        if (task.file().location().equals(path("g"))) {
          task.deletes().forEach(delete -> deletesOfG.add(delete.location()));
        }
      }
    }
    assertThat(deletesOfG).as(BACK, "C25").containsExactly(path("eq"));
  }

  /**
   * C26. A row delta whose conflict detection filter does not cover the data file it adds a
   * deletion vector for must not commit after another writer added one for the file: the check for
   * concurrently added DVs was scoped by the filter, and two DVs for one file leave the table
   * unplannable.
   */
  @Test
  void aConcurrentDvOutsideTheConflictFilterIsCaught() throws IOException {
    InMemoryCatalog catalog = catalog();
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
    Table table =
        catalog
            .buildTable(ID, SCHEMA)
            .withPartitionSpec(spec)
            .withProperty(TableProperties.FORMAT_VERSION, "3")
            .create();
    DataFile f =
        DataFiles.builder(spec)
            .withPath(path("f"))
            .withFileSizeInBytes(10)
            .withRecordCount(2)
            .withPartitionPath("id=2")
            .build();
    table.newFastAppend().appendFile(f).commit();
    long start = table.currentSnapshot().snapshotId();

    catchThrowable(
        () ->
            racing(
                    table,
                    () ->
                        catalog
                            .loadTable(ID)
                            .newRowDelta()
                            .addDeletes(dv(table, f, "other"))
                            .commit())
                .newRowDelta()
                .addDeletes(dv(table, f, "mine"))
                .validateFromSnapshot(start)
                .conflictDetectionFilter(Expressions.equal("id", 1))
                .validateNoConflictingDeleteFiles()
                .commit());

    assertThatCode(
            () -> {
              try (CloseableIterable<FileScanTask> tasks =
                  catalog.loadTable(ID).newScan().planFiles()) {
                tasks.forEach(task -> {});
              }
            })
        .as(BACK, "C26")
        .doesNotThrowAnyException();
  }

  /**
   * C27. A handle to a table another process dropped must fail every use with
   * NoSuchTableException: its first refresh threw it, and cleared the location that metastore
   * operations, Hive's and JDBC's among them, tell a dropped table from one not created yet by, so
   * the next refresh left the handle no metadata, and an update failed with a
   * NullPointerException.
   */
  @Test
  void aHandleToADroppedTableKeepsFailingWithNoSuchTable() {
    Map<String, String> metastore = new java.util.HashMap<>();
    org.apache.iceberg.io.FileIO io = new org.apache.iceberg.inmemory.InMemoryFileIO();
    String location = "mem:///" + UUID.randomUUID() + "/t";
    new MetastoreOperations(metastore, io)
        .commit(
            null,
            TableMetadata.newTableMetadata(
                SCHEMA, PartitionSpec.unpartitioned(), location, Map.of()));
    Table handle = new BaseTable(new MetastoreOperations(metastore, io), "t");
    handle.refresh();
    metastore.remove("t"); // dropped by another process

    assertThatThrownBy(handle::refresh).isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(handle::refresh).as(BACK, "C27").isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> handle.updateProperties().set("k", "v").commit())
        .as(BACK, "C27")
        .isInstanceOf(NoSuchTableException.class);
    assertThat(metastore).as(BACK, "C27").doesNotContainKey("t");
  }

  /**
   * C28. A JDBC commit whose UPDATE committed but whose reply was lost must commit: Iceberg's JDBC
   * client pool runs a statement again after its connection fails, which then matched no row, and
   * the CommitFailedException let Iceberg clean up the files of the commit the table now was
   * (apache/iceberg#18743). JdbcCatalog on SQLite, as Iceberg's own JDBC tests run it.
   */
  @Test
  void aJdbcCommitWhoseReplyIsLostCommits() throws IOException {
    java.nio.file.Path db = java.nio.file.Files.createTempFile("c28", ".db");
    boolean[] loseNextReply = {false};
    org.apache.iceberg.jdbc.JdbcCatalog catalog =
        new org.apache.iceberg.jdbc.JdbcCatalog(
            props -> new org.apache.iceberg.inmemory.InMemoryFileIO(),
            props -> new LostReplyPool(props.get(CatalogProperties.URI), props, loseNextReply),
            true);
    catalog.initialize(
        "c28",
        Map.of(
            CatalogProperties.URI, "jdbc:sqlite:" + db.toAbsolutePath(),
            CatalogProperties.WAREHOUSE_LOCATION, "mem:///" + UUID.randomUUID(),
            "jdbc.schema-version", "V1"));
    catalog.createNamespace(ID.namespace());
    Table table =
        catalog
            .buildTable(ID, SCHEMA)
            .withProperty(TableProperties.COMMIT_NUM_RETRIES, "0")
            .create();
    table.newFastAppend().appendFile(file("c28a")).commit();

    loseNextReply[0] = true;
    assertThatCode(() -> table.newFastAppend().appendFile(file("c28b")).commit())
        .as(BACK, "C28")
        .doesNotThrowAnyException();
    assertThat(loseNextReply[0]).as("the reply was lost").isFalse();
    assertThat(catalog.loadTable(ID).newScan().planFiles()).as(BACK, "C28").hasSize(2);
  }

  /** A JDBC client pool whose connection loses the reply of the next UPDATE of a table's row. */
  private static class LostReplyPool extends org.apache.iceberg.jdbc.JdbcClientPool {
    private final boolean[] loseNextReply;

    LostReplyPool(String url, Map<String, String> props, boolean[] loseNextReply) {
      super(url, props);
      this.loseNextReply = loseNextReply;
    }

    @Override
    protected java.sql.Connection newClient() {
      java.sql.Connection connection = super.newClient();
      return (java.sql.Connection)
          java.lang.reflect.Proxy.newProxyInstance(
              java.sql.Connection.class.getClassLoader(),
              new Class<?>[] {java.sql.Connection.class},
              (proxy, method, args) -> {
                Object result = invoke(connection, method, args);
                if (!method.getName().equals("prepareStatement")
                    || !(args[0] instanceof String)
                    || !((String) args[0]).startsWith("UPDATE iceberg_tables")) {
                  return result;
                }
                java.sql.PreparedStatement statement = (java.sql.PreparedStatement) result;
                return java.lang.reflect.Proxy.newProxyInstance(
                    java.sql.PreparedStatement.class.getClassLoader(),
                    new Class<?>[] {java.sql.PreparedStatement.class},
                    (p, m, a) -> {
                      Object out = invoke(statement, m, a);
                      if (m.getName().equals("executeUpdate") && loseNextReply[0]) {
                        loseNextReply[0] = false; // it ran; its reply is lost
                        throw new java.sql.SQLException("Connection reset (test)", "08006");
                      }
                      return out;
                    });
              });
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args)
        throws Exception {
      try {
        return method.invoke(target, args);
      } catch (java.lang.reflect.InvocationTargetException e) {
        if (e.getCause() instanceof Exception) {
          throw (Exception) e.getCause();
        }
        throw (Error) e.getCause();
      }
    }
  }

  /**
   * C29. A load whose metadata file a drop with purge deleted after the load read its location must
   * report the table dropped: metastore operations read the location, then the file, and reported
   * the file the catalog no longer names as missing (NotFoundException).
   */
  @Test
  void aRefreshRacingADropWithPurgeFindsTheTableDropped() {
    Map<String, String> metastore = new java.util.HashMap<>();
    java.util.concurrent.atomic.AtomicReference<Runnable> beforeMetadataRead =
        new java.util.concurrent.atomic.AtomicReference<>();
    org.apache.iceberg.io.FileIO io =
        new org.apache.iceberg.inmemory.InMemoryFileIO() {
          @Override
          public org.apache.iceberg.io.InputFile newInputFile(String path) {
            Runnable before = beforeMetadataRead.getAndSet(null);
            if (before != null) {
              before.run();
            }
            return super.newInputFile(path);
          }
        };
    String location = "mem:///" + UUID.randomUUID() + "/t";
    new MetastoreOperations(metastore, io)
        .commit(
            null,
            TableMetadata.newTableMetadata(
                SCHEMA, PartitionSpec.unpartitioned(), location, Map.of()));
    Table handle = new BaseTable(new MetastoreOperations(metastore, io), "t");
    handle.refresh();
    new BaseTable(new MetastoreOperations(metastore, io), "t")
        .updateProperties()
        .set("k", "v")
        .commit();
    // another process drops the table with purge between the handle's read of its new location and
    // its read of the file there
    beforeMetadataRead.set(() -> io.deleteFile(metastore.remove("t")));

    assertThatThrownBy(handle::refresh).as(BACK, "C29").isInstanceOf(NoSuchTableException.class);
    assertThat(beforeMetadataRead.get()).isNull();
  }

  /**
   * C30. A removal of several snapshots applied to a table's newer metadata, as a REST server
   * applies a client's remove-snapshots update (one with every id, as Iceberg 1.9.0's client and
   * other clients send it), must remove what the table still has of them: after another expiry
   * removed most of the same snapshots it names more than the table has, and Iceberg's builder,
   * which sized the snapshots it keeps as those it has less those it removes, threw
   * IllegalArgumentException ("arraySize cannot be negative").
   */
  @Test
  void aRemovalOfMoreSnapshotsThanTheTableHasApplies() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    for (String name : List.of("a", "b", "c")) {
      table.newFastAppend().appendFile(file(name)).commit();
    }
    TableMetadata base = ((HasTableOperations) table).operations().current();
    long head = base.currentSnapshot().snapshotId();
    Set<Long> older = new java.util.HashSet<>();
    base.snapshots().forEach(s -> older.add(s.snapshotId()));
    older.remove(head);

    // another writer's expiry removes them first; then this one's update reaches the server
    catalog.loadTable(ID).expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
        .cleanExpiredFiles(false).commit();
    assertThatCode(
            () ->
                applyAsRestServer(
                    catalog,
                    base,
                    List.of(new org.apache.iceberg.MetadataUpdate.RemoveSnapshots(older))))
        .as(BACK, "C30")
        .doesNotThrowAnyException();

    Table reloaded = catalog.loadTable(ID);
    assertThat(reloaded.snapshots()).hasSize(1);
    assertThat(reloaded.currentSnapshot().snapshotId()).isEqualTo(head);
  }

  /**
   * C31. An expiry must clean up only the files of the snapshots it removed: another writer's
   * removal landing between the expiry's commit and its cleanup's refresh (on any catalog; on a
   * REST catalog also before the server applies the expiry) left those snapshots in the base the
   * cleanup compared with the table, so it deleted what that writer kept (its manifest list) and,
   * cleaning up incrementally after that writer rolled main back, a data file live again.
   */
  @Test
  void anExpiryCleansUpOnlyTheSnapshotsItRemoved() {
    // X expires S2, keeping its files, just after Y's expiry of S1 (by id) commits
    InMemoryCatalog kept = catalog();
    long[] s = history(kept);
    String s2List = kept.loadTable(ID).snapshot(s[1]).manifestListLocation();
    afterItsCommit(kept, () -> kept.loadTable(ID).expireSnapshots().expireSnapshotId(s[1])
            .cleanExpiredFiles(false).commit())
        .expireSnapshots().expireSnapshotId(s[0]).commit();
    assertThat(exists(kept, s2List)).as(BACK, "C31").isTrue();

    // X rolls main back to S2, which reads b, and expires S3, keeping its files, just after Y's
    // expiry of what is older than S2 (S1, by age: incremental cleanup) commits
    InMemoryCatalog live = catalog();
    long[] t = history(live);
    Table y = afterItsCommit(live, () -> {
      Table x = live.loadTable(ID);
      x.manageSnapshots().rollbackTo(t[1]).commit();
      x.expireSnapshots().expireSnapshotId(t[2]).cleanExpiredFiles(false).commit();
    });
    y.expireSnapshots().expireOlderThan(y.snapshot(t[1]).timestampMillis()).commit();
    assertThat(exists(live, path("b"))).as(BACK, "C31").isTrue();
  }

  /**
   * C32. A partitions-table row must not depend on the order its manifests are read: Iceberg reads
   * them in parallel on the scan's plan executor and took a partition's spec_id (and, on a tie of
   * commit times, its last update) from the first file it read among those of its newest snapshot,
   * so where one snapshot adds files of one partition under two specs, two scans of one table
   * disagreed. The table: a row delta adding a data file of spec 0 and a position delete file of
   * spec 1, which only renames spec 0's field, in one partition; its manifests read in order and
   * in reverse.
   */
  @Test
  void aPartitionsRowIsTheSameInAnyManifestOrder() {
    Table table = TestMetadataTableOrder.tableWithOneSnapshotOverTwoSpecs(catalog());
    // the data manifest and the delete manifest
    assertThat(table.currentSnapshot().allManifests(table.io())).hasSize(2);
    String inOrder =
        TestMetadataTableOrder.partitionSpecIds(table, MoreExecutors.newDirectExecutorService());
    String reversed =
        TestMetadataTableOrder.partitionSpecIds(table, new TestMetadataTableOrder.Reversing(2));
    assertThat(reversed).as(BACK, "C32").isEqualTo(inOrder);
  }

  /**
   * C33. A JDBC set of a namespace's properties must land whole when another writer inserts or
   * removes one of its keys between its read of the properties and its writes: the set read them to
   * choose an INSERT or an UPDATE per key and ran each as a statement of its own, so the INSERT of
   * a key inserted since failed on the primary key (UncheckedSQLException) and the UPDATE of one
   * removed since matched no row (IllegalStateException, after the INSERT of the others committed).
   * JdbcCatalog on SQLite; the other writer is a second catalog on the same database.
   */
  @Test
  void aJdbcPropertySetRacingAnotherWriterLandsWhole() throws IOException {
    java.nio.file.Path db = java.nio.file.Files.createTempFile("c33", ".db");
    java.util.concurrent.atomic.AtomicReference<Runnable> beforeWrite =
        new java.util.concurrent.atomic.AtomicReference<>();
    org.apache.iceberg.jdbc.JdbcCatalog racing = jdbcCatalog(db, beforeWrite);
    org.apache.iceberg.jdbc.JdbcCatalog other =
        jdbcCatalog(db, new java.util.concurrent.atomic.AtomicReference<>());
    Namespace inserted = Namespace.of("inserted");
    Namespace removed = Namespace.of("removed");
    racing.createNamespace(inserted);
    racing.createNamespace(removed, Map.of("k", "v0"));

    beforeWrite.set(() -> other.setProperties(inserted, Map.of("k", "theirs")));
    assertThatCode(() -> racing.setProperties(inserted, Map.of("k", "mine")))
        .as(BACK, "C33")
        .doesNotThrowAnyException();
    assertThat(beforeWrite.get()).as("the other writer raced the set").isNull();
    assertThat(other.loadNamespaceMetadata(inserted)).as(BACK, "C33").containsEntry("k", "mine");

    beforeWrite.set(() -> other.removeProperties(removed, Set.of("k")));
    assertThatCode(() -> racing.setProperties(removed, Map.of("k", "mine", "n", "new")))
        .as(BACK, "C33")
        .doesNotThrowAnyException();
    assertThat(beforeWrite.get()).as("the other writer raced the set").isNull();
    assertThat(other.loadNamespaceMetadata(removed))
        .as(BACK, "C33")
        .containsEntry("k", "mine")
        .containsEntry("n", "new");
  }

  /**
   * C34. A JDBC namespace create that loses to a concurrent create of the namespace must report
   * that it exists: the create checked that the namespace was absent, then inserted its properties,
   * and the insert of a loser that checked before the winner inserted failed on the primary key, an
   * UncheckedSQLException (apache/iceberg#18759).
   */
  @Test
  void aJdbcNamespaceCreateLosingARaceReportsItExists() throws IOException {
    java.nio.file.Path db = java.nio.file.Files.createTempFile("c34", ".db");
    java.util.concurrent.atomic.AtomicReference<Runnable> beforeWrite =
        new java.util.concurrent.atomic.AtomicReference<>();
    org.apache.iceberg.jdbc.JdbcCatalog racing = jdbcCatalog(db, beforeWrite);
    org.apache.iceberg.jdbc.JdbcCatalog other =
        jdbcCatalog(db, new java.util.concurrent.atomic.AtomicReference<>());
    Namespace namespace = Namespace.of("created");

    beforeWrite.set(() -> other.createNamespace(namespace, Map.of("owner", "winner")));
    assertThatThrownBy(() -> racing.createNamespace(namespace, Map.of("owner", "loser")))
        .as(BACK, "C34")
        .isInstanceOf(AlreadyExistsException.class);
    assertThat(beforeWrite.get()).as("the other writer raced the create").isNull();
    assertThat(other.loadNamespaceMetadata(namespace))
        .as(BACK, "C34")
        .containsEntry("owner", "winner");
  }

  /**
   * C35. A transaction retried after a conflict must count each delete file it adds once in its
   * snapshot's summary: MergingSnapshotProducer counted them as it wrote its delete manifests, and
   * a commit into the transaction, on a table that merges manifests, cleaned up the new one it
   * merged, so the retry wrote it again and counted every delete file twice.
   */
  @Test
  void aRetriedTransactionCountsItsDeleteFilesOnce() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.buildTable(ID, SCHEMA)
        .withProperty(TableProperties.FORMAT_VERSION, "2")
        .withProperty(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
        .create();
    table.newFastAppend().appendFile(file("f0")).commit();
    table.newRowDelta().addDeletes(equalityDeletes("eq0")).commit();

    org.apache.iceberg.Transaction txn = table.newTransaction();
    txn.newRowDelta().addDeletes(equalityDeletes("eq1")).commit();
    Table other = catalog.loadTable(ID);
    other.manageSnapshots().createBranch("b", other.currentSnapshot().snapshotId()).commit();
    txn.commitTransaction(); // retries once

    assertThat(catalog.loadTable(ID).currentSnapshot().summary())
        .as(BACK, "C35")
        .containsEntry(org.apache.iceberg.SnapshotSummary.ADDED_DELETE_FILES_PROP, "1")
        .containsEntry(org.apache.iceberg.SnapshotSummary.TOTAL_DELETE_FILES_PROP, "2");
  }

  /**
   * C36: a transaction retried after a conflict applies its updates again at higher sequence
   * numbers, and a later update that kept an earlier one's manifest (here a delete of another
   * file) named it with the first attempt's sequence numbers, from ManifestFilterManager's cache:
   * on a v2 table its files read with too low a data sequence number, and an equality delete
   * committed between the attempts applied to them.
   */
  @Test
  void aRetriedTransactionKeepsTheSequenceNumbersOfItsManifests() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.buildTable(ID, SCHEMA)
        .withProperty(TableProperties.FORMAT_VERSION, "2")
        .create();
    table.newFastAppend().appendFile(file("f0")).commit();

    org.apache.iceberg.Transaction txn = table.newTransaction();
    txn.newFastAppend().appendFile(file("f1")).commit();
    txn.newDelete().deleteFile(file("f0")).commit(); // keeps the append's manifest
    Table other = catalog.loadTable(ID);
    other.newFastAppend().appendFile(file("f2")).commit();
    txn.commitTransaction(); // retries once, a sequence number higher

    Table now = catalog.loadTable(ID);
    org.apache.iceberg.Snapshot delete = now.currentSnapshot();
    org.apache.iceberg.Snapshot append = now.snapshot(delete.parentId());
    assertThat(delete.dataManifests(now.io()))
        .as(BACK, "C36")
        .filteredOn(manifest -> manifest.snapshotId() == append.snapshotId())
        .singleElement()
        .extracting(org.apache.iceberg.ManifestFile::sequenceNumber)
        .isEqualTo(append.sequenceNumber());
  }

  /**
   * C36, through the merge: a later update of a retried transaction that merged an earlier one's
   * manifest (here a delete that matches nothing, on a table that merges at two manifests) reused
   * the first attempt's merged manifest, from ManifestMergeManager's cache, when the commits that
   * caused the retry left main's manifests as they were (here a row delta that adds only deletes,
   * which on v3 also leaves the append its first row id): its entries carried the first attempt's
   * sequence numbers, so the transaction's files read below their snapshot's, and an equality
   * delete committed between the attempts applied to them.
   */
  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  void aRetriedTransactionMergesItsManifestsAtTheirSequenceNumbers(int formatVersion) {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.buildTable(ID, SCHEMA)
        .withProperty(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion))
        .withProperty(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
        .create();
    table.newFastAppend().appendFile(file("f0")).commit();

    org.apache.iceberg.Transaction txn = table.newTransaction();
    txn.newFastAppend().appendFile(file("f1")).commit();
    txn.newDelete().deleteFile(path("absent")).commit(); // merges the table's manifest and f1's
    catalog.loadTable(ID).newRowDelta().addDeletes(equalityDeletes("eq0")).commit();
    txn.commitTransaction(); // retries once, a sequence number higher, on the same manifests

    Table now = catalog.loadTable(ID);
    org.apache.iceberg.Snapshot delete = now.currentSnapshot();
    org.apache.iceberg.Snapshot append = now.snapshot(delete.parentId());
    assertThat(now.newScan().planFiles())
        .as(BACK, "C36")
        .filteredOn(task -> task.file().location().equals(path("f1")))
        .singleElement()
        .extracting(task -> task.file().dataSequenceNumber())
        .isEqualTo(append.sequenceNumber());
  }

  /**
   * C38: a metadata-table task rebuilt from JSON, as Flink ships each split of a files,
   * all-manifests or entries table, loads a FileIO of its own by name (FileIOParser), and nothing
   * closed it, so a reader left one FileIO open for every split it read (on S3, a client and its
   * connections until a finalizer warns of it). Read three such tasks to their end: the FileIOs
   * they loaded must not stay open one a task (the fork's task closes its own; a shared one would
   * pass too).
   */
  @Test
  void metadataTableTasksRebuiltFromJsonLeaveNoFileIOOpenEach() throws IOException {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    for (int i = 0; i < 3; i++) {
      table.newFastAppend().appendFile(file("f" + i)).commit(); // a manifest each
    }
    Table files = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.FILES);

    CountedFileIO.OPEN.set(0);
    int tasks = 0;
    int rows = 0;
    try (org.apache.iceberg.io.CloseableIterable<FileScanTask> planned =
        files.newScan().planFiles()) {
      for (FileScanTask task : planned) {
        String json =
            org.apache.iceberg.ScanTaskParser.toJson(task)
                .replace(
                    '"' + org.apache.iceberg.inmemory.InMemoryFileIO.class.getName() + '"',
                    '"' + CountedFileIO.class.getName() + '"');
        FileScanTask shipped = org.apache.iceberg.ScanTaskParser.fromJson(json, true);
        try (org.apache.iceberg.io.CloseableIterable<StructLike> read =
            shipped.asDataTask().rows()) {
          for (StructLike ignored : read) {
            rows++;
          }
        }
        tasks++;
      }
    }

    assertThat(tasks).as("a task a manifest").isEqualTo(3);
    assertThat(rows).as("a data file a manifest").isEqualTo(3);
    assertThat(CountedFileIO.OPEN.get()).as(BACK, "C38").isLessThanOrEqualTo(1);
  }

  /**
   * C38, a split cut short: Flink rebuilds a split's tasks from JSON at once and reads them in
   * turn, so when a read fails (or the job is cancelled while it reads), the split's later tasks are
   * never read. Rebuild three files-table tasks as one split's, the first of whose manifests is
   * gone, and read the split as Flink's reader does, closing what it opened: the first read fails,
   * the others never start, and the FileIOs the tasks loaded must not stay open one a task.
   */
  @Test
  void metadataTableTasksOfASplitWhoseReadFailedLeaveNoFileIOOpenEach() throws IOException {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    for (int i = 0; i < 3; i++) {
      table.newFastAppend().appendFile(file("f" + i)).commit(); // a manifest each
    }
    Table files = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.FILES);

    CountedFileIO.OPEN.set(0);
    List<FileScanTask> split = new ArrayList<>();
    String gone = null;
    try (org.apache.iceberg.io.CloseableIterable<FileScanTask> planned =
        files.newScan().planFiles()) {
      for (FileScanTask task : planned) {
        gone = gone == null ? task.file().location() : gone;
        String json =
            org.apache.iceberg.ScanTaskParser.toJson(task)
                .replace(
                    '"' + org.apache.iceberg.inmemory.InMemoryFileIO.class.getName() + '"',
                    '"' + CountedFileIO.class.getName() + '"');
        split.add(org.apache.iceberg.ScanTaskParser.fromJson(json, true));
      }
    }
    table.io().deleteFile(gone);

    assertThat(split).as("a task a manifest").hasSize(3);
    assertThatThrownBy(
            () -> {
              for (FileScanTask task : split) {
                try (org.apache.iceberg.io.CloseableIterator<StructLike> rows =
                    task.asDataTask().rows().iterator()) {
                  while (rows.hasNext()) {
                    rows.next();
                  }
                }
              }
            })
        .as("the read of the split's first task")
        .isInstanceOf(org.apache.iceberg.exceptions.NotFoundException.class);
    assertThat(CountedFileIO.OPEN.get()).as(BACK, "C38").isLessThanOrEqualTo(1);
  }

  /**
   * C41: a merging commit drops the delete files older than every data file it keeps, and took a
   * manifest without live files, which a fast append keeps from its parent, for data as old as
   * the commit that wrote it: an equality delete committed with that removal stayed past a commit
   * that read its manifest, when every live data file was newer.
   */
  @Test
  void aCommitAfterAFastAppendDropsTheDeletesNoRowNeeds() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.buildTable(ID, SCHEMA)
        .withProperty(TableProperties.FORMAT_VERSION, "2")
        .create();
    table.newFastAppend().appendFile(file("f0")).commit();
    table.newRowDelta() // its manifest of f0 has no live file
        .removeRows(file("f0"))
        .addDeletes(equalityDeletes("eq"))
        .commit();
    table.newFastAppend().appendFile(file("f1")).appendFile(file("f2")).commit();
    table.newDelete().deleteFile(file("f2")).commit(); // reads the delete manifests

    assertThat(catalog.loadTable(ID).currentSnapshot().summary())
        .as(BACK, "C41")
        .containsEntry(org.apache.iceberg.SnapshotSummary.REMOVED_DELETE_FILES_PROP, "1");
  }

  /**
   * C42: a merging commit's manifest managers counted each manifest they merged or filtered as they
   * wrote the result, and kept the count across attempts, so a commit retried after another writer
   * changed the table summarized, in manifests-replaced, the manifests an earlier attempt merged
   * or filtered that its list does not replace: a merge append whose first attempt merged the
   * table's two manifests and whose retry merged three said 5; a delete whose first attempt
   * rewrote a manifest another writer then rewrote said 2.
   */
  @Test
  void aRetriedCommitCountsTheManifestsItsListReplaced() {
    InMemoryCatalog merges = catalog();
    Table table = merges.buildTable(ID, SCHEMA)
        .withProperty(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
        .create();
    table.newFastAppend().appendFile(file("f0")).commit();
    table.newFastAppend().appendFile(file("f1")).commit();
    racing(table, () -> merges.loadTable(ID).newFastAppend().appendFile(file("f2")).commit())
        .newAppend()
        .appendFile(file("f3"))
        .commit(); // merges the table's two manifests, then, retried, its three

    assertThat(merges.loadTable(ID).currentSnapshot().summary())
        .as(BACK, "C42")
        .containsEntry(org.apache.iceberg.SnapshotSummary.REPLACED_MANIFESTS_COUNT, "3");

    InMemoryCatalog filters = catalog();
    Table other = filters.createTable(ID, SCHEMA);
    other.newFastAppend().appendFile(file("f0")).appendFile(file("f1")).appendFile(file("f2"))
        .commit();
    racing(other, () -> filters.loadTable(ID).newDelete().deleteFile(file("f2")).commit())
        .newDelete()
        .deleteFile(file("f0"))
        .commit(); // rewrites the table's manifest, then, retried, the other writer's

    assertThat(filters.loadTable(ID).currentSnapshot().summary())
        .as(BACK, "C42")
        .containsEntry(org.apache.iceberg.SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
  }

  /**
   * C43: a new partition spec or schema took the highest id the table had plus one, so once an
   * expiry with metadata cleanup removed the one with the highest id (the table back on an older
   * one), the next took its id. A writer holding files of the removed spec committed them under
   * the new spec, which read their partition values with its own transform, so a scan of their
   * partition missed them; and a REST client whose base named the removed schema passed the
   * requirement on the current schema id, putting back a column another writer had dropped and
   * a name it had changed.
   */
  @Test
  void aRemovedSpecOrSchemaIdNeverNamesAnother() {
    InMemoryCatalog catalog = catalog();
    Table table = catalog.createTable(ID, SCHEMA);
    table.updateSpec().addField("id").commit(); // spec 1, identity(id)
    DataFile idOne = file(table.spec(), "id-1"); // id=1
    AppendFiles append = table.newFastAppend().appendFile(idOne);

    Table other = catalog.loadTable(ID);
    other.updateSpec().removeField("id").commit(); // spec 0 again
    other.expireSnapshots().cleanExpiredMetadata(true).commit();
    other.updateSpec().addField(Expressions.bucket("id", 8)).commit(); // bucket[8](1) is 4
    catchThrowable(append::commit);

    Table appended = catalog.loadTable(ID);
    if (appended.currentSnapshot() != null) {
      assertThat(appended.newScan().filter(Expressions.equal("id", 1)).planFiles())
          .as(BACK, "C43")
          .extracting(task -> task.file().location())
          .containsExactly(idOne.location());
    }

    TableIdentifier id = TableIdentifier.of("ns", "schemas");
    Table schemas =
        catalog.createTable(
            id,
            new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "data", Types.StringType.get())));
    schemas.updateSchema().addColumn("x", Types.IntegerType.get()).commit(); // schema 1
    TableMetadata base = ((HasTableOperations) schemas).operations().current();
    Schema renamed = schemas.updateSchema().renameColumn("x", "y").apply();
    List<org.apache.iceberg.MetadataUpdate> rename =
        TableMetadata.buildFrom(base).setCurrentSchema(renamed, base.lastColumnId()).build()
            .changes();

    Table writer = catalog.loadTable(id);
    writer.updateSchema().deleteColumn("x").commit(); // schema 0 again
    writer.expireSnapshots().cleanExpiredMetadata(true).commit();
    writer.updateSchema().renameColumn("data", "payload").commit(); // no new column
    Types.StructType expected = writer.schema().asStruct();
    catchThrowable(() -> applyAsRestServer(catalog, id, base, rename));

    assertThat(catalog.loadTable(id).schema().asStruct()).as(BACK, "C43").isEqualTo(expected);
  }

  /**
   * C44: a new view version took the highest version id the view had plus one, and with {@code
   * version.history.num-entries} at 1 and an earlier version current (a replace with an earlier
   * definition makes its version current again), the builder's expiry dropped the version with the
   * highest id, whose id the next new version then took. A REST client's revert to a version it
   * read sends that version's id, with no requirement but the view's UUID, and a server set
   * whatever definition held the id by then current.
   */
  @Test
  void aViewVersionIdNeverNamesAnotherDefinition() {
    InMemoryCatalog catalog = catalog();
    TableIdentifier id = TableIdentifier.of("ns", "v");
    org.apache.iceberg.view.View view = createView(catalog, id, "select 'a'");
    replaceView(view, "select 'b'"); // version 2
    replaceView(view, "select 'a'"); // version 1 again
    view.updateProperties()
        .set(org.apache.iceberg.view.ViewProperties.VERSION_HISTORY_SIZE, "1")
        .commit();
    replaceView(view, "select 'c'");

    assertThat(catalog.loadView(id).currentVersion().versionId())
        .as(BACK + " (select 'c' took the id of select 'b')", "C44")
        .isGreaterThan(2);

    // a REST client reverting to 'b', version 2 of the view it read, after another writer went
    // back to 'a' keeping one version and on to 'd' and 'e'
    TableIdentifier staleId = TableIdentifier.of("ns", "stale");
    org.apache.iceberg.view.View stale = createView(catalog, staleId, "select 'a'");
    replaceView(stale, "select 'b'");
    replaceView(stale, "select 'c'");
    org.apache.iceberg.view.ViewMetadata base =
        ((org.apache.iceberg.view.BaseView) stale).operations().current();
    org.apache.iceberg.view.ViewVersion b = base.version(2);
    List<org.apache.iceberg.MetadataUpdate> revert =
        org.apache.iceberg.view.ViewMetadata.buildFrom(base)
            .setCurrentVersion(
                org.apache.iceberg.view.ImmutableViewVersion.builder()
                    .from(b)
                    .versionId(base.currentVersionId() + 1)
                    .timestampMillis(System.currentTimeMillis())
                    .build(),
                base.schemasById().get(b.schemaId()))
            .build()
            .changes();

    org.apache.iceberg.view.View writer = catalog.loadView(staleId);
    replaceView(writer, "select 'a'");
    writer
        .updateProperties()
        .set(org.apache.iceberg.view.ViewProperties.VERSION_HISTORY_SIZE, "1")
        .commit();
    replaceView(writer, "select 'd'");
    writer
        .updateProperties()
        .set(org.apache.iceberg.view.ViewProperties.VERSION_HISTORY_SIZE, "10")
        .commit();
    replaceView(writer, "select 'e'");
    catchThrowable(
        () ->
            org.apache.iceberg.rest.CatalogHandlers.updateView(
                catalog,
                staleId,
                org.apache.iceberg.rest.requests.UpdateTableRequest.create(
                    null,
                    org.apache.iceberg.UpdateRequirements.forReplaceView(base, revert),
                    revert)));

    assertThat(catalog.loadView(staleId).sqlFor("spark").sql())
        .as(BACK + " (the revert to select 'b' made select 'd' current)", "C44")
        .isIn("select 'b'", "select 'e'");
  }

  /**
   * C45. A commit whose table a drop with purge deleted after the commit's refresh read it must
   * report the table dropped: a commit's attempt refreshes the table, then reads the manifest list
   * of the snapshot it builds on, and reported the list the catalog no longer names as missing
   * (NotFoundException), which its retry does not catch.
   */
  @Test
  void aCommitRacingADropWithPurgeFindsTheTableDropped() {
    Map<String, String> metastore = new java.util.HashMap<>();
    java.util.concurrent.atomic.AtomicReference<Runnable> beforeListRead =
        new java.util.concurrent.atomic.AtomicReference<>();
    org.apache.iceberg.io.FileIO io =
        new org.apache.iceberg.inmemory.InMemoryFileIO() {
          @Override
          public org.apache.iceberg.io.InputFile newInputFile(String path) {
            if (path.contains("/snap-")) {
              Runnable before = beforeListRead.getAndSet(null);
              if (before != null) {
                before.run();
              }
            }
            return super.newInputFile(path);
          }
        };
    String location = "mem:///" + UUID.randomUUID() + "/t";
    new MetastoreOperations(metastore, io)
        .commit(
            null,
            TableMetadata.newTableMetadata(
                SCHEMA, PartitionSpec.unpartitioned(), location, Map.of()));
    new BaseTable(new MetastoreOperations(metastore, io), "t")
        .newFastAppend()
        .appendFile(file("c45-a"))
        .commit();
    Table handle = new BaseTable(new MetastoreOperations(metastore, io), "t");
    String list = handle.currentSnapshot().manifestListLocation();
    // another process drops the table with purge between the commit's refresh and its read of the
    // manifest list of the snapshot it builds on
    beforeListRead.set(
        () -> {
          io.deleteFile(metastore.remove("t"));
          io.deleteFile(list);
        });

    assertThatThrownBy(() -> handle.newAppend().appendFile(file("c45-b")).commit())
        .as(BACK, "C45")
        .isInstanceOf(NoSuchTableException.class);
    assertThat(beforeListRead.get()).isNull();
  }

  /**
   * C46: a replace kept the properties of columns its new schema lacks, among them a column's
   * metrics mode ({@code write.metadata.metrics.column.<name>}), which Iceberg checks against the
   * schema on every property update: after a replace that dropped a column with a metrics mode,
   * every property update of the table, of any key, failed until the key was removed.
   */
  @Test
  void aReplaceDropsTheMetricsModeOfAColumnItDrops() {
    InMemoryCatalog catalog = catalog();
    Table table =
        catalog.createTable(
            ID,
            new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "c0", Types.IntegerType.get())));
    String mode = TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "c0";
    table.updateProperties().set(mode, "full").commit();

    catalog.newReplaceTableTransaction(ID, SCHEMA, false).commitTransaction();

    Table replaced = catalog.loadTable(ID);
    assertThat(replaced.properties()).as(BACK, "C46").doesNotContainKey(mode);
    assertThatCode(() -> replaced.updateProperties().set("k", "v").commit())
        .as(BACK, "C46")
        .doesNotThrowAnyException();
  }

  /** Where C47's canary expires: in a table's transaction, or one nested in a catalog's. */
  enum ExpiringIn {
    TABLE_TRANSACTION,
    CATALOG_TRANSACTION
  }

  /**
   * C47: a transaction's expiry cleaned up, once the transaction committed, against the
   * transaction's metadata rather than the table it committed into. A REST server applies the
   * transaction's updates to the table as it is when they arrive ({@code remove-snapshots} carries
   * no requirement), so after another writer's cherry-pick of the snapshot the expiry removes; the
   * transaction's metadata lacks the pick, and the cleanup deleted the data file it put on main. A
   * REST catalog over InMemoryCatalog, the pick landing on the server just before the expiry's
   * commit; the expiry in a table transaction, and in a table's transaction nested in a catalog
   * transaction (the fork's core-perf API).
   */
  @ParameterizedTest
  @EnumSource(ExpiringIn.class)
  void aTransactionsExpiryKeepsTheFilesOfASnapshotCherryPickedMeanwhile(ExpiringIn expiringIn)
      throws IOException {
    InMemoryCatalog backend = catalog();
    java.util.concurrent.atomic.AtomicReference<Runnable> beforeCommit =
        new java.util.concurrent.atomic.AtomicReference<>();
    org.apache.iceberg.rest.RESTCatalogAdapter adapter =
        new org.apache.iceberg.rest.RESTCatalogAdapter(backend) {
          // a table's commit, or a catalog transaction's
          @Override
          protected <T extends org.apache.iceberg.rest.RESTResponse> T execute(
              org.apache.iceberg.rest.HTTPRequest request,
              Class<T> responseType,
              java.util.function.Consumer<org.apache.iceberg.rest.responses.ErrorResponse> errors,
              java.util.function.Consumer<Map<String, String>> responseHeaders,
              org.apache.iceberg.rest.ParserContext parserContext) {
            if (request.method() == org.apache.iceberg.rest.HTTPRequest.HTTPMethod.POST
                && (request.path().endsWith("/tables/t")
                    || request.path().endsWith("/transactions/commit"))) {
              Runnable race = beforeCommit.getAndSet(null);
              if (race != null) {
                race.run();
              }
            }
            return super.execute(request, responseType, errors, responseHeaders, parserContext);
          }
        };
    try (org.apache.iceberg.rest.RESTCatalog rest =
        new org.apache.iceberg.rest.RESTCatalog(
            org.apache.iceberg.catalog.SessionCatalog.SessionContext.createEmpty(),
            config -> adapter)) {
      rest.initialize(
          "rest",
          Map.of(
              CatalogProperties.URI,
              "http://localhost:8181",
              CatalogProperties.FILE_IO_IMPL,
              org.apache.iceberg.inmemory.InMemoryFileIO.class.getName()));
      String picked = "c47-" + UUID.randomUUID();
      Table table = rest.createTable(ID, SCHEMA);
      try (java.io.OutputStream out = table.io().newOutputFile(path(picked)).createOrOverwrite()) {
        out.write(1);
      }
      table.newFastAppend().appendFile(file("a")).commit();
      long s1 = table.currentSnapshot().snapshotId();
      table.newFastAppend().appendFile(file(picked)).stageOnly().commit();
      table.refresh();
      long staged =
          java.util.stream.StreamSupport.stream(table.snapshots().spliterator(), false)
              .mapToLong(org.apache.iceberg.Snapshot::snapshotId)
              .filter(id -> id != s1)
              .findFirst()
              .orElseThrow();
      table.newFastAppend().appendFile(file("b")).commit();

      beforeCommit.set(() -> backend.loadTable(ID).manageSnapshots().cherrypick(staged).commit());
      if (expiringIn == ExpiringIn.TABLE_TRANSACTION) {
        Transaction txn = rest.loadTable(ID).newTransaction();
        txn.expireSnapshots().expireSnapshotId(staged).commit();
        txn.commitTransaction();
      } else {
        org.apache.iceberg.catalog.CatalogTransaction catalogTx =
            rest.createTransaction(
                org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
        Transaction nested = catalogTx.asCatalog().loadTable(ID).newTransaction();
        nested.expireSnapshots().expireSnapshotId(staged).commit();
        nested.commitTransaction();
        catalogTx.commitTransaction();
      }

      assertThat(beforeCommit.get()).as("the cherry-pick raced the expiry").isNull();
      Table now = backend.loadTable(ID);
      assertThat(now.snapshot(staged)).as("the expiry removed the staged snapshot").isNull();
      assertThat(exists(backend, path(picked))).as(BACK, "C47").isTrue();
    }
  }

  private static org.apache.iceberg.view.View createView(
      InMemoryCatalog catalog, TableIdentifier id, String sql) {
    return catalog
        .buildView(id)
        .withSchema(SCHEMA)
        .withDefaultNamespace(id.namespace())
        .withQuery("spark", sql)
        .create();
  }

  private static void replaceView(org.apache.iceberg.view.View view, String sql) {
    view.replaceVersion()
        .withSchema(SCHEMA)
        .withDefaultNamespace(Namespace.of("ns"))
        .withQuery("spark", sql)
        .commit();
  }

  /** The tables' in-memory FileIO, counting its instances that are open, loaded by name. */
  public static class CountedFileIO extends org.apache.iceberg.inmemory.InMemoryFileIO {
    static final java.util.concurrent.atomic.AtomicInteger OPEN =
        new java.util.concurrent.atomic.AtomicInteger();
    private final java.util.concurrent.atomic.AtomicBoolean open =
        new java.util.concurrent.atomic.AtomicBoolean();

    @Override
    public void initialize(Map<String, String> properties) {
      super.initialize(properties);
      if (open.compareAndSet(false, true)) {
        OPEN.incrementAndGet();
      }
    }

    @Override
    public void close() {
      if (open.compareAndSet(true, false)) {
        OPEN.decrementAndGet();
      }
      super.close();
    }
  }

  /** An equality delete file of one row, unpartitioned, named {@code name}. */
  private static DeleteFile equalityDeletes(String name) {
    return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
        .ofEqualityDeletes(1)
        .withPath(path(name))
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  /**
   * A JdbcCatalog on the SQLite database {@code db} whose connections run what {@code beforeWrite}
   * holds before preparing each statement that writes namespace properties.
   */
  private static org.apache.iceberg.jdbc.JdbcCatalog jdbcCatalog(
      java.nio.file.Path db, java.util.concurrent.atomic.AtomicReference<Runnable> beforeWrite) {
    org.apache.iceberg.jdbc.JdbcCatalog catalog =
        new org.apache.iceberg.jdbc.JdbcCatalog(
            props -> new org.apache.iceberg.inmemory.InMemoryFileIO(),
            props ->
                new org.apache.iceberg.jdbc.JdbcClientPool(props.get(CatalogProperties.URI), props) {
                  @Override
                  protected java.sql.Connection newClient() {
                    java.sql.Connection connection = super.newClient();
                    return (java.sql.Connection)
                        java.lang.reflect.Proxy.newProxyInstance(
                            java.sql.Connection.class.getClassLoader(),
                            new Class<?>[] {java.sql.Connection.class},
                            (proxy, method, args) -> {
                              if (method.getName().equals("prepareStatement")
                                  && args[0] instanceof String
                                  && (((String) args[0])
                                          .startsWith("INSERT INTO iceberg_namespace_properties")
                                      || ((String) args[0])
                                          .startsWith("UPDATE iceberg_namespace_properties"))) {
                                Runnable before = beforeWrite.getAndSet(null);
                                if (before != null) {
                                  before.run();
                                }
                              }
                              return LostReplyPool.invoke(connection, method, args);
                            });
                  }
                },
            true);
    catalog.initialize(
        "c33",
        Map.of(
            CatalogProperties.URI, "jdbc:sqlite:" + db.toAbsolutePath(),
            CatalogProperties.WAREHOUSE_LOCATION, "mem:///" + UUID.randomUUID()));
    return catalog;
  }

  /**
   * A table with S1 appending a, S2 appending b (which exists in storage), S3 deleting b, each a
   * millisecond after the last; their ids.
   */
  private static long[] history(InMemoryCatalog catalog) {
    Table table = catalog.createTable(ID, SCHEMA);
    try (java.io.OutputStream out = table.io().newOutputFile(path("b")).createOrOverwrite()) {
      out.write(1);
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    table.newFastAppend().appendFile(file("a")).commit();
    long s1 = table.currentSnapshot().snapshotId();
    laterThan(table.currentSnapshot().timestampMillis());
    table.newFastAppend().appendFile(file("b")).commit();
    long s2 = table.currentSnapshot().snapshotId();
    laterThan(table.currentSnapshot().timestampMillis());
    table.newDelete().deleteFile(path("b")).commit();
    return new long[] {s1, s2, table.currentSnapshot().snapshotId()};
  }

  /** Whether {@code location} exists in {@code catalog}'s storage (InMemoryFileIO throws if not). */
  private static boolean exists(InMemoryCatalog catalog, String location) {
    try {
      return catalog.loadTable(ID).io().newInputFile(location).exists();
    } catch (org.apache.iceberg.exceptions.NotFoundException e) {
      return false;
    }
  }

  /** Waits until the clock passes {@code millis}. */
  private static void laterThan(long millis) {
    while (System.currentTimeMillis() <= millis) {
      Thread.onSpinWait();
    }
  }

  /**
   * The table {@code ID} of {@code catalog}, through operations that run {@code other} once, just
   * after their first commit lands.
   */
  private static Table afterItsCommit(InMemoryCatalog catalog, Runnable other) {
    TableOperations ops = ((HasTableOperations) catalog.loadTable(ID)).operations();
    boolean[] ran = {false};
    TableOperations wrapped =
        new TableOperations() {
          @Override
          public TableMetadata current() {
            return ops.current();
          }

          @Override
          public TableMetadata refresh() {
            return ops.refresh();
          }

          @Override
          public void commit(TableMetadata base, TableMetadata metadata) {
            ops.commit(base, metadata);
            if (!ran[0]) {
              ran[0] = true;
              other.run();
            }
          }

          @Override
          public org.apache.iceberg.io.FileIO io() {
            return ops.io();
          }

          @Override
          public org.apache.iceberg.encryption.EncryptionManager encryption() {
            return ops.encryption();
          }

          @Override
          public String metadataFileLocation(String fileName) {
            return ops.metadataFileLocation(fileName);
          }

          @Override
          public org.apache.iceberg.io.LocationProvider locationProvider() {
            return ops.locationProvider();
          }

          @Override
          public long newSnapshotId() {
            return ops.newSnapshotId();
          }
        };
    return new org.apache.iceberg.BaseTable(wrapped, "c.ns.t");
  }

  /**
   * A metastore's table operations, over a map of table names to metadata locations, that report a
   * dropped table as Hive's and JDBC's do: a refresh that finds no table throws
   * NoSuchTableException if the operations have a current metadata location, and otherwise takes
   * the table for one not created yet.
   */
  private static class MetastoreOperations extends org.apache.iceberg.BaseMetastoreTableOperations {
    private final Map<String, String> metastore;
    private final org.apache.iceberg.io.FileIO io;

    MetastoreOperations(Map<String, String> metastore, org.apache.iceberg.io.FileIO io) {
      this.metastore = metastore;
      this.io = io;
    }

    @Override
    protected String tableName() {
      return "t";
    }

    @Override
    public org.apache.iceberg.io.FileIO io() {
      return io;
    }

    @Override
    protected void doRefresh() {
      String location = metastore.get("t");
      if (location == null) {
        if (currentMetadataLocation() != null) {
          throw new NoSuchTableException("Table t was dropped");
        }
        disableRefresh();
        return;
      }
      refreshFromMetadataLocation(location);
    }

    @Override
    protected void doCommit(TableMetadata base, TableMetadata metadata) {
      String expected = base == null ? null : base.metadataFileLocation();
      if (!java.util.Objects.equals(metastore.get("t"), expected)) {
        throw new CommitFailedException("Table t changed");
      }
      metastore.put("t", writeNewMetadataIfRequired(base == null, metadata));
    }
  }

  /** Applies updates computed on {@code base}, as a REST server applies a client's commit. */
  private static void applyAsRestServer(
      InMemoryCatalog catalog, TableMetadata base, List<org.apache.iceberg.MetadataUpdate> updates) {
    applyAsRestServer(catalog, ID, base, updates);
  }

  private static void applyAsRestServer(
      InMemoryCatalog catalog,
      TableIdentifier id,
      TableMetadata base,
      List<org.apache.iceberg.MetadataUpdate> updates) {
    org.apache.iceberg.rest.CatalogHandlers.updateTable(
        catalog,
        id,
        org.apache.iceberg.rest.requests.UpdateTableRequest.create(
            id, org.apache.iceberg.UpdateRequirements.forUpdateTable(base, updates), updates));
  }

  /** As another writer, partitions an unpartitioned table and expires its unpartitioned spec. */
  private static void removeUnpartitionedSpec(InMemoryCatalog catalog, TableIdentifier id) {
    Table table = catalog.loadTable(id);
    table.updateSpec().addField("id").commit();
    table.expireSnapshots().cleanExpiredMetadata(true).commit();
  }

  /**
   * {@code table}, through operations that run {@code otherWriter} just before their first commit,
   * whose attempt it then invalidates.
   */
  private static Table racing(Table table, Runnable otherWriter) {
    boolean[] raced = {false};
    return new BaseTable(new Forwarding(table) {
      @Override
      public void commit(TableMetadata base, TableMetadata metadata) {
        if (!raced[0]) {
          raced[0] = true;
          otherWriter.run();
        }
        super.commit(base, metadata);
      }
    }, table.name());
  }

  /** The operations of {@code table}, for a test to override some of. */
  private static class Forwarding implements TableOperations {
    private final TableOperations ops;

    Forwarding(Table table) {
      this.ops = ((HasTableOperations) table).operations();
    }

    @Override
    public TableMetadata current() {
      return ops.current();
    }

    @Override
    public TableMetadata refresh() {
      return ops.refresh();
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
      ops.commit(base, metadata);
    }

    @Override
    public org.apache.iceberg.io.FileIO io() {
      return ops.io();
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return ops.metadataFileLocation(fileName);
    }

    @Override
    public org.apache.iceberg.io.LocationProvider locationProvider() {
      return ops.locationProvider();
    }
  }

  private static InMemoryCatalog catalog() {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize(
        "c", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "mem:///" + UUID.randomUUID()));
    catalog.createNamespace(Namespace.of("ns"));
    return catalog;
  }

  private static String path(String name) {
    return "mem:///data/" + name + ".parquet";
  }

  private static DataFile file(String name) {
    return file(PartitionSpec.unpartitioned(), name);
  }

  private static DataFile file(PartitionSpec spec, String name) {
    DataFiles.Builder file =
        DataFiles.builder(spec).withPath(path(name)).withFileSizeInBytes(10).withRecordCount(1);
    return spec.isPartitioned() ? file.withPartitionPath("id=1").build() : file.build();
  }

  /** A deletion vector of one row of {@code data}, in its partition, named {@code name}. */
  private static DeleteFile dv(Table table, DataFile data, String name) {
    return FileMetadata.deleteFileBuilder(table.specs().get(data.specId()))
        .ofPositionDeletes()
        .withFormat(FileFormat.PUFFIN)
        .withPath(path(name) + ".puffin")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .withPartition(data.partition())
        .withReferencedDataFile(data.location())
        .withContentOffset(4)
        .withContentSizeInBytes(6)
        .build();
  }

  /** A deletion vector of one row of {@code data}. */
  private static DeleteFile dv(Table table, DataFile data) {
    return FileMetadata.deleteFileBuilder(table.spec())
        .ofPositionDeletes()
        .withFormat(FileFormat.PUFFIN)
        .withPath(data.location() + ".puffin")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .withReferencedDataFile(data.location())
        .withContentOffset(4)
        .withContentSizeInBytes(6)
        .build();
  }

  /** The first row id of each data file a scan of the table's main branch plans. */
  private static Map<String, Long> rowIds(Table table) {
    Map<String, Long> ids = new TreeMap<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> ids.put(task.file().location(), task.file().firstRowId()));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return ids;
  }

  /** The first_row_id column of a files metadata table, by file_path. */
  private static Map<String, Long> firstRowIds(Table table, MetadataTableType type) {
    Table files = MetadataTableUtils.createMetadataTableInstance(table, type);
    List<Types.NestedField> fields = files.schema().columns();
    int path = fields.indexOf(files.schema().findField("file_path"));
    int rowId = fields.indexOf(files.schema().findField("first_row_id"));
    Map<String, Long> ids = new TreeMap<>();
    try (CloseableIterable<FileScanTask> tasks = files.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
          rows.forEach(row -> ids.put(row.get(path, String.class), row.get(rowId, Long.class)));
        }
      }
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return ids;
  }
}
