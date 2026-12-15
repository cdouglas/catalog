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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.GenericManifestFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.io.InlineDeltaCodec.AddManifestUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.AddSnapshotUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.DeltaUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.RemoveManifestUpdate;
import org.apache.iceberg.io.InlineDeltaCodec.SetSnapshotRefUpdate;
import org.apache.iceberg.types.Types;
import org.intentlog.LogView;
import org.intentlog.Replay;
import org.intentlog.Replica;
import org.intentlog.fileio.AtomicFileLog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A pooled manifest's entry never changes (SPEC_ML.md, AddManifestDelta; the pool is a dedup
 * dictionary): every inline list that names a path shares the pool's entry for it. A table update
 * that adds a pooled path with an entry that differs in any field does not apply, whether a delta
 * or a full update carries it, and one that adds it with an equal entry applies and leaves the
 * pool's entry as it was. Writers never send the first (an update that would change a pooled entry
 * evicts the table): these records are made by hand.
 */
class TestPooledManifests {
  private static final String CATALOG = "mem:///w/catalog-c";
  private final TableIdentifier id = TableIdentifier.of("ns", "t");
  private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

  private TableMetadata base;
  private long head;
  private CatalogLog log;
  private Replica<CatalogState> read;
  private int tblId;
  private String prefix;
  private String moved; // the manifest the head lists last: the first append's
  private ManifestFile pooled;

  @BeforeEach
  void twoAppends() {
    LogCatalog catalog = LocalCatalogMode.APPEND_ML.catalog(io, "mem:///w", "c", Map.of());
    catalog.createNamespace(Namespace.of("ns"));
    Table table = catalog.createTable(
        id, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
    table.newFastAppend().appendFile(file("f1")).commit();
    table.newFastAppend().appendFile(file("f2")).commit();
    base = ((HasTableOperations) catalog.loadTable(id)).operations().current();
    head = base.currentSnapshot().snapshotId();

    log = CatalogTestSupport.log(io, CATALOG);
    read = log.read();
    CatalogState state = read.state();
    tblId = state.tableId(id);
    prefix = state.manifestListPrefix(tblId);
    List<String> list = state.snapshotManifests(tblId).get(head);
    assertThat(list).hasSize(2);
    moved = list.get(1);
    pooled = state.manifestPool(tblId).get(moved);
    assertThat(pooled.snapshotId()).isNotEqualTo(head);
  }

  @Test
  void aDeltaThatAddsAPooledManifestWithAnEqualEntryApplies() {
    ManifestFile equal = GenericManifestFile.copyOf(pooled).build();
    Replica<CatalogState> landed = commitDelta(moveToFront(equal));

    assertThat(landed.state().snapshotManifests(tblId).get(33L)).containsExactly(moved, other());
    assertThat(landed.state().manifestPool(tblId).get(moved))
        .as("the pool keeps its entry")
        .isSameAs(read.state().manifestPool(tblId).get(moved));
    assertThat(rejectedInTheLog()).isEmpty();
    CheckpointRoundTrip.assertEveryWrite(io);
  }

  @Test
  void aDeltaThatRestatesAPooledManifestDoesNotApply() {
    // the same move, its entry claiming the new snapshot added the manifest
    ManifestFile restated = GenericManifestFile.copyOf(pooled).withSnapshotId(33L).build();
    assertThatThrownBy(() -> commitDelta(moveToFront(restated)))
        .isInstanceOf(CommitFailedException.class);

    assertThat(log.counts().conflictReasons())
        .containsExactly(Map.entry(ProtoCodec.POOL_RESTATED, 1L));
    assertThat(rejectedInTheLog()).containsExactly(Map.entry(ProtoCodec.POOL_RESTATED, 1L));
    CatalogState after = CatalogTestSupport.log(io, CATALOG).read().state();
    assertThat(after.snapshotManifests(tblId)).doesNotContainKey(33L);
    assertThat(CatalogState.Builder.samePoolEntry(after.manifestPool(tblId).get(moved), pooled))
        .isTrue();
  }

  @Test
  void aFullUpdateThatRestatesAPooledManifestDoesNotApply() {
    // the table as it is, its manifest updates giving the head's manifest another entry
    ManifestFile restated = GenericManifestFile.copyOf(pooled).withSnapshotId(head).build();
    byte[] manifests = InlineDeltaCodec.encodeDelta(
        List.of(new AddManifestUpdate(head, restated, prefix, 0)), base.lastUpdatedMillis() + 1);
    CatalogState state = read.state();
    assertThatThrownBy(
            () ->
                new CatalogMutation(read)
                    .updateTableInlineWithManifests(
                        id, state.inlineMetadata(tblId), state.inlineMetadataCodec(tblId),
                        manifests)
                    .commit(log))
        .isInstanceOf(CommitFailedException.class);

    assertThat(rejectedInTheLog()).containsExactly(Map.entry(ProtoCodec.POOL_RESTATED, 1L));
    assertThat(CatalogTestSupport.log(io, CATALOG).read().state().manifestPool(tblId).get(moved)
            .snapshotId())
        .isEqualTo(pooled.snapshotId());
  }

  @Test
  void aDeltaThatNamesANewManifestTwiceWithEqualEntriesApplies() {
    String path = base.location() + "/metadata/twice-m0.avro";
    Replica<CatalogState> landed = commitDelta(
        twoListsNaming(newManifest(path, 3L), newManifest(path, 3L)));

    assertThat(landed.state().snapshotManifests(tblId).get(33L)).first().isEqualTo(path);
    assertThat(landed.state().snapshotManifests(tblId).get(34L)).first().isEqualTo(path);
    assertThat(landed.state().manifestPool(tblId).get(path).sequenceNumber()).isEqualTo(3L);
    assertThat(rejectedInTheLog()).isEmpty();
    CheckpointRoundTrip.assertEveryWrite(io);
  }

  /**
   * Bug 136 (record restates its own manifest): a record whose lists name one path the pool lacks
   * with two entries (round p26-r0's rebase.4, a retried transaction's two snapshots, the
   * manifest's sequence numbers differing, before C36 was fixed) passed the check against the pool
   * before it, and replay then pooled one entry over the other (under the replay check, a {@code
   * ReplayCheckError}). It restates its own pooled entry: it does not apply.
   */
  @Test
  void aDeltaThatNamesANewManifestTwiceWithDifferentEntriesDoesNotApply() {
    String path = base.location() + "/metadata/twice-m0.avro";
    assertThatThrownBy(() -> commitDelta(
            twoListsNaming(newManifest(path, 3L), newManifest(path, 4L))))
        .isInstanceOf(CommitFailedException.class);

    assertThat(log.counts().conflictReasons())
        .containsExactly(Map.entry(ProtoCodec.POOL_RESTATED, 1L));
    assertThat(rejectedInTheLog()).containsExactly(Map.entry(ProtoCodec.POOL_RESTATED, 1L));
    CatalogState after = CatalogTestSupport.log(io, CATALOG).read().state();
    assertThat(after.snapshotManifests(tblId)).doesNotContainKeys(33L, 34L);
    assertThat(after.manifestPool(tblId)).doesNotContainKey(path);
  }

  /**
   * A writer whose commit's lists name one manifest path with two entries (Bug 137 (writer compared
   * only row ids)) writes a metadata file, as for a list that would restate a pooled entry, rather
   * than send a record that replay refuses on every retry: each list file holds its own entry.
   */
  @Test
  void aCommitWhoseListsNameAManifestTwiceWithDifferentEntriesWritesAMetadataFile() {
    LogCatalog catalog = LocalCatalogMode.APPEND_ML.catalog(io, "mem:///w", "c", Map.of());
    org.apache.iceberg.TableOperations ops =
        ((HasTableOperations) catalog.loadTable(id)).operations();
    TableMetadata current = ops.current();
    String path = current.location() + "/metadata/twice-m0.avro";
    List<ManifestFile> headList = current.currentSnapshot().allManifests(io);
    long seq = current.lastSequenceNumber();
    TableMetadata metadata = TableMetadata.buildFrom(current)
        .setBranchSnapshot(inlineSnapshot(33L, seq + 1, newManifest(path, seq + 1), headList),
            "main")
        .setBranchSnapshot(inlineSnapshot(34L, seq + 2, newManifest(path, seq + 2), headList),
            "b")
        .build();

    ops.commit(current, metadata);

    Table table = LocalCatalogMode.APPEND_ML.catalog(io, "mem:///w", "c", Map.of()).loadTable(id);
    assertThat(((HasTableOperations) table).operations().current().metadataFileLocation())
        .as("the table is in a metadata file")
        .doesNotStartWith("inline:");
    assertThat(table.snapshot(33L).allManifests(io).get(0).sequenceNumber()).isEqualTo(seq + 1);
    assertThat(table.snapshot(34L).allManifests(io).get(0).sequenceNumber()).isEqualTo(seq + 2);
    assertThat(rejectedInTheLog()).isEmpty();
  }

  private org.apache.iceberg.Snapshot inlineSnapshot(
      long snapshotId, long seq, ManifestFile first, List<ManifestFile> rest) {
    List<ManifestFile> manifests = new ArrayList<>();
    manifests.add(first);
    manifests.addAll(rest);
    return new org.apache.iceberg.InlineSnapshot(
        seq, snapshotId, head, base.lastUpdatedMillis() + snapshotId, "append",
        Map.of("operation", "append"), base.currentSchemaId(), null, null, null, manifests);
  }

  /** A data manifest at {@code path} the head's snapshot added, at sequence number {@code seq}. */
  private ManifestFile newManifest(String path, long seq) {
    return InlineDeltaCodec.manifestFile(pooled, path, seq, seq, pooled.firstRowId());
  }

  /**
   * New snapshots 33, main's new head, and 34, branch b's, both on the head, each listing {@code
   * first} and {@code second} first, before the head's manifests.
   */
  private List<DeltaUpdate> twoListsNaming(ManifestFile first, ManifestFile second) {
    Map<String, String> summary = new HashMap<>();
    summary.put("operation", "append");
    List<DeltaUpdate> updates = new ArrayList<>();
    updates.add(new AddSnapshotUpdate(
        33L, "", summary, false, List.of(), 0L, null, null, head, null, null, null));
    updates.add(new AddSnapshotUpdate(
        34L, "", summary, false, List.of(), 0L, null, null, head, null, null, null));
    updates.add(new SetSnapshotRefUpdate("main", 33L, "branch", 0, 0L, 0L));
    updates.add(new SetSnapshotRefUpdate("b", 34L, "branch", 0, 0L, 0L));
    updates.add(new AddManifestUpdate(33L, first, prefix, 0));
    updates.add(new AddManifestUpdate(34L, second, prefix, 0));
    return updates;
  }

  /** The head's other manifest, the second append's. */
  private String other() {
    return read.state().snapshotManifests(tblId).get(head).get(0);
  }

  /**
   * A new snapshot 33, main's new head, whose list is its parent's with the parent's last manifest
   * moved to the front, sent as {@code entry}.
   */
  private List<DeltaUpdate> moveToFront(ManifestFile entry) {
    Map<String, String> summary = new HashMap<>();
    summary.put("operation", "replace");
    List<DeltaUpdate> updates = new ArrayList<>();
    updates.add(new AddSnapshotUpdate(
        33L, "", summary, false, List.of(), 0L, null, null, head, null, null, null));
    updates.add(new SetSnapshotRefUpdate("main", 33L, "branch", 0, 0L, 0L));
    updates.add(new RemoveManifestUpdate(33L, new int[] {1}));
    updates.add(new AddManifestUpdate(33L, entry, prefix, 0));
    return updates;
  }

  private Replica<CatalogState> commitDelta(List<DeltaUpdate> updates) {
    byte[] delta = InlineDeltaCodec.encodeDelta(updates, base.lastUpdatedMillis() + 1, base);
    return new CatalogMutation(read).updateTableInlineDelta(id, delta).commit(log);
  }

  /** Why replay rejected each record that landed in the catalog's log, counted by reason. */
  private Map<String, Long> rejectedInTheLog() {
    LogView view;
    try (InputStream in = io.newInputFile(CATALOG).newStream()) {
      view = AtomicFileLog.decode(in.readAllBytes());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    Map<String, Long> reasons = new TreeMap<>();
    Replay.replay(CatalogStateMachine.INSTANCE, view.checkpoint().orElse(null), view.records(),
        null, (record, reason) -> reasons.merge(reason, 1L, Long::sum));
    return reasons;
  }

  private static org.apache.iceberg.DataFile file(String name) {
    return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
        .withPath("mem:///data/" + name + ".parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }
}
