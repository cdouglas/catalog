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

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.types.Types;
import org.intentlog.Replica;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Tests for InlineDeltaCodec: encoding, decoding, and application of
 * structured metadata deltas to TableMetadata.
 */
public class TestInlineDelta {

  /**
   * Stable test timestamp passed into {@link InlineDeltaCodec#encodeDelta(List, long)}.
   * The wire format requires {@code last_updated_ms} (field 2); these tests don't care
   * about its exact value, only that it round-trips. Picked far enough in the future
   * (~year 2096) that it's always {@code >= base.lastUpdatedMillis()} — TableMetadata.Builder
   * rejects updates with an earlier timestamp than the latest metadata-log entry.
   */
  static final long TEST_TS = 4_000_000_000_000L;

  /** Creates a minimal valid TableMetadata for testing. */
  static TableMetadata baseMetadata() {
    Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.optional(2, "data", Types.StringType.get()));
    return TableMetadata.buildFromEmpty()
        .setLocation("s3://bucket/warehouse/db/tbl")
        .setCurrentSchema(schema, 2)
        .addPartitionSpec(PartitionSpec.unpartitioned())
        .addSortOrder(SortOrder.unsorted())
        .assignUUID()
        .discardChanges()
        .build();
  }

  /**
   * Encodes a TableMetadata using the gzip(JSON) inline codec — the test
   * default for inline-TM bytes. Pair with {@link #parseMetadataBytes} to
   * round-trip.
   */
  static byte[] metadataBytes(TableMetadata meta) {
    return InlineMetadataCodecs.JSON_GZIP.encode(meta);
  }

  /** Decodes inline-TM bytes that were produced by {@link #metadataBytes}. */
  static TableMetadata parseMetadataBytes(byte[] bytes) {
    return InlineMetadataCodecs.JSON_GZIP.decodeFull(bytes, null);
  }

  // ============================================================
  // SetTableProperties
  // ============================================================

  @Nested
  class SetTablePropertiesTests {

    @Test
    void setPropertyApplies() {
      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetPropertiesUpdate(
              Map.of("write.format.default", "parquet"), Set.of()));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(deltaBytes).updates;
      assertThat(decoded).hasSize(1);
      assertThat(decoded.get(0)).isInstanceOf(InlineDeltaCodec.SetPropertiesUpdate.class);

      TableMetadata result = InlineDeltaCodec.applyUpdates(baseMetadata(), decoded);
      assertThat(result.properties()).containsEntry("write.format.default", "parquet");
    }

    @Test
    void removePropertyApplies() {
      // Start with a property
      TableMetadata base = TableMetadata.buildFrom(baseMetadata())
          .setProperties(Map.of("key1", "val1", "key2", "val2"))
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetPropertiesUpdate(Map.of(), Set.of("key1")));

      TableMetadata result = InlineDeltaCodec.applyUpdates(base, updates);
      assertThat(result.properties()).doesNotContainKey("key1");
      assertThat(result.properties()).containsEntry("key2", "val2");
    }

    @Test
    void setAndRemoveInSameUpdate() {
      TableMetadata base = TableMetadata.buildFrom(baseMetadata())
          .setProperties(Map.of("old", "value"))
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetPropertiesUpdate(
              Map.of("new", "value"), Set.of("old")));

      TableMetadata result = InlineDeltaCodec.applyUpdates(base, updates);
      assertThat(result.properties()).containsEntry("new", "value");
      assertThat(result.properties()).doesNotContainKey("old");
    }

    @Test
    void deltaAppliedViaActionOnInlineTable() {
      // Full integration: create inline table, apply delta via action
      TableMetadata base = baseMetadata();
      byte[] baseBytes = metadataBytes(base);

      // Build delta
      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetPropertiesUpdate(
              Map.of("engine", "spark"), Set.of()));
      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);

      // Build catalog with inline table, apply delta action
      byte[] file = TestProtoActions.catalog()
          .ns(1, 0, "db", 1)
          .inlineTbl(1, 1, "tbl", 1, baseBytes, "")
          .build();

      ProtoCodec.Transaction txn = TestProtoActions.txn(
          ProtoCodec.UpdateTableInlineAction.delta(1, 1, deltaBytes));

      org.apache.iceberg.catalog.Namespace ns = org.apache.iceberg.catalog.Namespace.of("db");
      org.apache.iceberg.catalog.TableIdentifier tbl =
          org.apache.iceberg.catalog.TableIdentifier.of(ns, "tbl");

      Replica<CatalogState> result = TestProtoActions.apply(file, txn);
      assertThat(result.state().isInlineTable(result.state().tableId(tbl))).isTrue();
      assertThat(result.state().tableVersion(result.state().tableId(tbl))).isEqualTo(2);

      // Verify the updated metadata
      byte[] updatedMeta = result.state().inlineMetadata(result.state().tableId(tbl));
      TableMetadata updated = parseMetadataBytes(updatedMeta);
      assertThat(updated.properties()).containsEntry("engine", "spark");
    }
  }

  // ============================================================
  // SetTableLocation
  // ============================================================

  @Nested
  class SetTableLocationTests {

    @Test
    void setLocationApplies() {
      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetLocationUpdate("s3://new-bucket/table"));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(deltaBytes).updates;
      assertThat(decoded).hasSize(1);

      TableMetadata result = InlineDeltaCodec.applyUpdates(baseMetadata(), decoded);
      assertThat(result.location()).isEqualTo("s3://new-bucket/table");
    }
  }

  // ============================================================
  // AddSchema / SetCurrentSchema
  // ============================================================

  @Nested
  class SchemaTests {

    @Test
    void addSchemaAndSetCurrent() {
      Schema newSchema = new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()),
          Types.NestedField.optional(3, "ts", Types.TimestampType.withoutZone()));
      String schemaJson = org.apache.iceberg.SchemaParser.toJson(newSchema);

      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.AddSchemaUpdate(1, 3, schemaJson.getBytes(StandardCharsets.UTF_8)),
          new InlineDeltaCodec.SetCurrentSchemaUpdate(1));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(deltaBytes).updates;
      assertThat(decoded).hasSize(2);

      TableMetadata result = InlineDeltaCodec.applyUpdates(baseMetadata(), decoded);
      assertThat(result.currentSchemaId()).isEqualTo(1);
      assertThat(result.schema().columns()).hasSize(3);
    }

    @Test
    void encodeDecodeRoundtrip() {
      InlineDeltaCodec.SetCurrentSchemaUpdate update =
          new InlineDeltaCodec.SetCurrentSchemaUpdate(42);
      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;
      assertThat(decoded).hasSize(1);
      assertThat(decoded.get(0)).isInstanceOf(InlineDeltaCodec.SetCurrentSchemaUpdate.class);
      assertThat(((InlineDeltaCodec.SetCurrentSchemaUpdate) decoded.get(0)).schemaId).isEqualTo(42);
    }
  }

  // ============================================================
  // SetDefaultSortOrder / SetDefaultPartitionSpec
  // ============================================================

  @Nested
  class DefaultTests {

    @Test
    void setDefaultSortOrderRoundtrip() {
      InlineDeltaCodec.SetDefaultSortOrderUpdate update =
          new InlineDeltaCodec.SetDefaultSortOrderUpdate(5);
      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;
      assertThat(decoded).hasSize(1);
      assertThat(((InlineDeltaCodec.SetDefaultSortOrderUpdate) decoded.get(0)).orderId)
          .isEqualTo(5);
    }

    @Test
    void setDefaultSpecRoundtrip() {
      InlineDeltaCodec.SetDefaultSpecUpdate update =
          new InlineDeltaCodec.SetDefaultSpecUpdate(3);
      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;
      assertThat(decoded).hasSize(1);
      assertThat(((InlineDeltaCodec.SetDefaultSpecUpdate) decoded.get(0)).specId).isEqualTo(3);
    }
  }

  // ============================================================
  // AddSortOrder — typed binary grammar (no JSON on the wire)
  // ============================================================

  @Nested
  class SortOrderTests {

    /** Schema with one field per Iceberg primitive that admits every transform we encode. */
    private Schema schemaForTransforms() {
      return new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()),
          Types.NestedField.required(3, "name", Types.StringType.get()));
    }

    /** Round-trips every transform vocabulary entry through encode → decode → apply. */
    @Test
    void coversEveryTransformKind() {
      Schema schema = schemaForTransforms();
      SortOrder order = SortOrder.builderFor(schema).withOrderId(7)
          .asc("id", NullOrder.NULLS_FIRST)
          .desc(org.apache.iceberg.expressions.Expressions.bucket("name", 16), NullOrder.NULLS_LAST)
          .asc(org.apache.iceberg.expressions.Expressions.truncate("name", 4), NullOrder.NULLS_FIRST)
          .asc(org.apache.iceberg.expressions.Expressions.year("ts"), NullOrder.NULLS_FIRST)
          .asc(org.apache.iceberg.expressions.Expressions.month("ts"), NullOrder.NULLS_FIRST)
          .asc(org.apache.iceberg.expressions.Expressions.day("ts"), NullOrder.NULLS_FIRST)
          .asc(org.apache.iceberg.expressions.Expressions.hour("ts"), NullOrder.NULLS_FIRST)
          .build();

      InlineDeltaCodec.AddSortOrderUpdate update =
          InlineDeltaCodec.AddSortOrderUpdate.fromSortOrder(order);

      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;
      assertThat(decoded).hasSize(1);
      InlineDeltaCodec.AddSortOrderUpdate d =
          (InlineDeltaCodec.AddSortOrderUpdate) decoded.get(0);
      assertThat(d.orderId).isEqualTo(7);
      assertThat(d.fields).hasSize(7);

      // Property: re-rendering the decoded update's JSON matches the original
      // SortOrderParser.toJson(order). Catches upstream Iceberg adding new
      // sort-field fields — our binary grammar would drop them, the synthesized
      // JSON would diverge, this test would fail.
      assertThat(d.toJson()).isEqualTo(SortOrderParser.toJson(order));
    }

    /**
     * Apply-path sanity check: a decoded AddSortOrder applied to a TableMetadata
     * yields a SortOrder with the same fields, in the same order, with the same
     * transform/direction/null-order. The order id is incidental — Iceberg's
     * Builder reassigns ids via {@code reuseOrCreateNewSortOrderId}, so we
     * compare against the last-added order rather than asserting a specific id.
     */
    @Test
    void decodedAddSortOrderAppliesCorrectly() {
      Schema schema = schemaForTransforms();
      SortOrder order = SortOrder.builderFor(schema).withOrderId(3)
          .desc("id", NullOrder.NULLS_LAST)
          .asc(org.apache.iceberg.expressions.Expressions.bucket("name", 8), NullOrder.NULLS_FIRST)
          .build();

      InlineDeltaCodec.AddSortOrderUpdate update =
          InlineDeltaCodec.AddSortOrderUpdate.fromSortOrder(order);
      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;

      TableMetadata base = TableMetadata.buildFromEmpty()
          .setLocation("s3://bucket/warehouse/db/tbl")
          .setCurrentSchema(schema, 3)
          .addPartitionSpec(PartitionSpec.unpartitioned())
          .addSortOrder(SortOrder.unsorted())
          .assignUUID()
          .discardChanges()
          .build();
      TableMetadata result = InlineDeltaCodec.applyUpdates(base, decoded);
      SortOrder applied = result.sortOrders().get(result.sortOrders().size() - 1);
      assertThat(applied.fields()).hasSize(order.fields().size());
      for (int i = 0; i < order.fields().size(); i++) {
        assertThat(applied.fields().get(i).transform().toString())
            .isEqualTo(order.fields().get(i).transform().toString());
        assertThat(applied.fields().get(i).direction()).isEqualTo(order.fields().get(i).direction());
        assertThat(applied.fields().get(i).nullOrder()).isEqualTo(order.fields().get(i).nullOrder());
      }
    }
  }

  // ============================================================
  // SetSnapshotRef
  // ============================================================

  @Nested
  class SnapshotRefTests {

    @Test
    void encodeDecodeRoundtrip() {
      InlineDeltaCodec.SetSnapshotRefUpdate update =
          new InlineDeltaCodec.SetSnapshotRefUpdate(
              "main", 12345L, "branch", 10, 86400000L, 0);

      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;
      assertThat(decoded).hasSize(1);
      InlineDeltaCodec.SetSnapshotRefUpdate d =
          (InlineDeltaCodec.SetSnapshotRefUpdate) decoded.get(0);
      assertThat(d.refName).isEqualTo("main");
      assertThat(d.snapshotId).isEqualTo(12345L);
      assertThat(d.refType).isEqualTo("branch");
      assertThat(d.minSnapshotsToKeep).isEqualTo(10);
      assertThat(d.maxSnapshotAgeMs).isEqualTo(86400000L);
    }
  }

  // ============================================================
  // CompactSummary
  // ============================================================

  @Nested
  class CompactSummaryTests {

    @Test
    void addSnapshotEncodeDecodeRoundtrip() {
      Map<String, String> summary = Map.of(
          "operation", "append",
          "added-data-files", "5",
          "added-records", "1000",
          "total-data-files", "50",
          "total-records", "10000");

      InlineDeltaCodec.AddSnapshotUpdate update =
          new InlineDeltaCodec.AddSnapshotUpdate(
              99887766L, "123-uuid.avro", summary, 5000L, 0, 0);

      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;
      assertThat(decoded).hasSize(1);
      InlineDeltaCodec.AddSnapshotUpdate d =
          (InlineDeltaCodec.AddSnapshotUpdate) decoded.get(0);
      assertThat(d.snapshotId).isEqualTo(99887766L);
      assertThat(d.manifestListSuffix).isEqualTo("123-uuid.avro");
      assertThat(d.timestampDeltaMs).isEqualTo(5000L);
      assertThat(d.summary).containsEntry("operation", "append");
      assertThat(d.summary).containsEntry("added-data-files", "5");
      assertThat(d.summary).containsEntry("total-records", "10000");
    }

    @Test
    void extraSummaryFieldsPreserved() {
      Map<String, String> summary = new java.util.HashMap<>();
      summary.put("operation", "overwrite");
      summary.put("added-data-files", "1");
      summary.put("custom-engine-field", "spark-3.5");

      InlineDeltaCodec.AddSnapshotUpdate update =
          new InlineDeltaCodec.AddSnapshotUpdate(1L, "snap.avro", summary, 0, 0, 0);

      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(update), TestInlineDelta.TEST_TS);
      InlineDeltaCodec.AddSnapshotUpdate d =
          (InlineDeltaCodec.AddSnapshotUpdate) InlineDeltaCodec.decodeDelta(bytes).updates.get(0);
      assertThat(d.summary).containsEntry("operation", "overwrite");
      assertThat(d.summary).containsEntry("custom-engine-field", "spark-3.5");
    }

    /**
     * Regression: when an AddSnapshotUpdate is decoded with a null
     * parentSnapshotId (the wire shape produced by computeDelta when
     * {@code snap.parentId() == null} — the replace-transaction case where the
     * new snapshot is intentionally rooted), {@code applyTo} must NOT fall back
     * to {@code base.currentSnapshot()}. The old fallback re-parented the
     * replacement snapshot onto the prior incarnation; the manifest carry-
     * forward in {@code applyDeltaWithManifests} then inherited the prior
     * snapshot's manifest list into the replacement, leaving every concurrent-
     * replace test with one extra data file in scope.
     */
    @Test
    void addSnapshotApplyToHonorsNullParentEvenWhenBaseHasCurrentSnapshot() {
      // Build a base TableMetadata that already has a current snapshot — the
      // condition under which the old fallback was triggered.
      Map<String, String> originSummary = new java.util.HashMap<>();
      originSummary.put("operation", "append");
      InlineDeltaCodec.AddSnapshotUpdate origin = new InlineDeltaCodec.AddSnapshotUpdate(
          11L, "origin.avro", originSummary, 0L, 0, /* addedRows */ null,
          /* parentSnapshotId */ null, /* firstRowId */ null, /* keyId */ null);
      TableMetadata baseWithCurrent = origin.applyTo(baseMetadata(), "");
      baseWithCurrent = TableMetadata.buildFrom(baseWithCurrent)
          .setBranchSnapshot(11L, org.apache.iceberg.SnapshotRef.MAIN_BRANCH)
          .build();
      assertThat(baseWithCurrent.currentSnapshot()).isNotNull();

      // Apply a second AddSnapshot whose parentSnapshotId is explicitly null
      // (replace-transaction shape).
      Map<String, String> replacementSummary = new java.util.HashMap<>();
      replacementSummary.put("operation", "append");
      InlineDeltaCodec.AddSnapshotUpdate replacement = new InlineDeltaCodec.AddSnapshotUpdate(
          22L, "replacement.avro", replacementSummary, 0L, 0, /* addedRows */ null,
          /* parentSnapshotId */ null, /* firstRowId */ null, /* keyId */ null);
      TableMetadata afterReplacement = replacement.applyTo(baseWithCurrent, "");

      assertThat(afterReplacement.snapshot(22L).parentId())
          .as("explicit null parent must not fall back to base.currentSnapshot()")
          .isNull();
    }
  }

  // ============================================================
  // Multiple updates in single delta
  // ============================================================

  @Nested
  class MultiUpdateTests {

    @Test
    void multipleUpdatesApplyInOrder() {
      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetPropertiesUpdate(
              Map.of("k1", "v1"), Set.of()),
          new InlineDeltaCodec.SetLocationUpdate("s3://new/location"),
          new InlineDeltaCodec.SetPropertiesUpdate(
              Map.of("k2", "v2"), Set.of()));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(deltaBytes).updates;
      assertThat(decoded).hasSize(3);

      TableMetadata result = InlineDeltaCodec.applyUpdates(baseMetadata(), decoded);
      assertThat(result.properties()).containsEntry("k1", "v1");
      assertThat(result.properties()).containsEntry("k2", "v2");
      assertThat(result.location()).isEqualTo("s3://new/location");
    }

    @Test
    void deltaVersionMismatchRejectsTransaction() {
      TableMetadata base = baseMetadata();
      byte[] baseBytes = metadataBytes(base);

      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetPropertiesUpdate(Map.of("k", "v"), Set.of()));
      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);

      byte[] file = TestProtoActions.catalog()
          .ns(1, 0, "db", 1)
          .inlineTbl(1, 1, "tbl", 3, baseBytes, "")
          .build();

      // Version 1 doesn't match actual 3
      ProtoCodec.Transaction txn = TestProtoActions.txn(
          ProtoCodec.UpdateTableInlineAction.delta(1, 1, deltaBytes));
      Replica<CatalogState> result = TestProtoActions.apply(file, txn);
      assertThat(result.committed().contains(txn.id())).isFalse();
    }
  }

  // ============================================================
  // computeDelta
  // ============================================================

  @Nested
  class ComputeDeltaTests {

    @Test
    void identicalMetadataReturnsNull() {
      TableMetadata meta = baseMetadata();
      assertThat(InlineDeltaCodec.computeDelta(meta, meta, "")).isNull();
    }

    @Test
    void propertyChangeProducesDelta() {
      TableMetadata oldMeta = baseMetadata();
      TableMetadata newMeta = TableMetadata.buildFrom(oldMeta)
          .setProperties(Map.of("engine", "spark"))
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> delta =
          InlineDeltaCodec.computeDelta(oldMeta, newMeta, "");
      assertThat(delta).isNotNull();
      assertThat(delta).hasSize(1);
      assertThat(delta.get(0)).isInstanceOf(InlineDeltaCodec.SetPropertiesUpdate.class);
      InlineDeltaCodec.SetPropertiesUpdate u =
          (InlineDeltaCodec.SetPropertiesUpdate) delta.get(0);
      assertThat(u.updated).containsEntry("engine", "spark");
    }

    @Test
    void propertyRemovalProducesDelta() {
      TableMetadata oldMeta = TableMetadata.buildFrom(baseMetadata())
          .setProperties(Map.of("key", "val"))
          .discardChanges().build();
      TableMetadata newMeta = TableMetadata.buildFrom(oldMeta)
          .removeProperties(Set.of("key"))
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> delta =
          InlineDeltaCodec.computeDelta(oldMeta, newMeta, "");
      assertThat(delta).isNotNull();
      InlineDeltaCodec.SetPropertiesUpdate u =
          (InlineDeltaCodec.SetPropertiesUpdate) delta.get(0);
      assertThat(u.removed).contains("key");
    }

    @Test
    void locationChangeProducesDelta() {
      TableMetadata oldMeta = baseMetadata();
      TableMetadata newMeta = TableMetadata.buildFrom(oldMeta)
          .setLocation("s3://new-bucket/table")
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> delta =
          InlineDeltaCodec.computeDelta(oldMeta, newMeta, "");
      assertThat(delta).isNotNull();
      assertThat(delta.stream()
          .filter(d -> d instanceof InlineDeltaCodec.SetLocationUpdate)
          .count()).isEqualTo(1);
    }

    @Test
    void schemaEvolutionProducesDelta() {
      TableMetadata oldMeta = baseMetadata();
      Schema newSchema = new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()),
          Types.NestedField.optional(3, "ts", Types.TimestampType.withoutZone()));
      TableMetadata newMeta = TableMetadata.buildFrom(oldMeta)
          .setCurrentSchema(newSchema, 3)
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> delta =
          InlineDeltaCodec.computeDelta(oldMeta, newMeta, "");
      assertThat(delta).isNotNull();
      // Should have AddSchema + SetCurrentSchema
      assertThat(delta.stream()
          .filter(d -> d instanceof InlineDeltaCodec.AddSchemaUpdate).count())
          .isGreaterThanOrEqualTo(1);
      assertThat(delta.stream()
          .filter(d -> d instanceof InlineDeltaCodec.SetCurrentSchemaUpdate).count())
          .isEqualTo(1);
    }

    @Test
    void deltaRoundtripPreservesProperties() {
      TableMetadata oldMeta = baseMetadata();
      TableMetadata newMeta = TableMetadata.buildFrom(oldMeta)
          .setProperties(Map.of("a", "1", "b", "2"))
          .setLocation("s3://moved")
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> delta =
          InlineDeltaCodec.computeDelta(oldMeta, newMeta, "");
      byte[] encoded = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(encoded).updates;
      TableMetadata applied = InlineDeltaCodec.applyUpdates(oldMeta, decoded);

      assertThat(applied.properties()).containsEntry("a", "1");
      assertThat(applied.properties()).containsEntry("b", "2");
      assertThat(applied.location()).isEqualTo("s3://moved");
    }
  }

  // ============================================================
  // Statistics files
  // ============================================================

  @Nested
  class StatisticsTests {

    private org.apache.iceberg.StatisticsFile stats(long snapshotId, String path, int blobs) {
      List<org.apache.iceberg.BlobMetadata> metadata = new java.util.ArrayList<>();
      for (int field = 1; field <= blobs; field++) {
        metadata.add(new org.apache.iceberg.GenericBlobMetadata(
            "apache-datasketches-theta-v1", snapshotId, 7, List.of(field),
            Map.of("ndv", String.valueOf(1000 + field))));
      }
      return new org.apache.iceberg.GenericStatisticsFile(
          snapshotId, "s3://bucket/table/metadata/" + path + ".stats", 512L * blobs,
          128L * blobs, metadata);
    }

    private org.apache.iceberg.PartitionStatisticsFile partitionStats(long snapshotId) {
      return org.apache.iceberg.ImmutableGenericPartitionStatisticsFile.builder()
          .snapshotId(snapshotId)
          .path("s3://bucket/table/metadata/partition-stats-" + snapshotId + ".parquet")
          .fileSizeInBytes(4096)
          .build();
    }

    /**
     * Statistics files set, replaced and removed, and partition statistics files too, are a delta
     * that replays to the writer's files, in the writer's order (errata D9 until 2026-11-16: the
     * commit went as full metadata).
     */
    @Test
    void setReplacedAndRemovedStatisticsRoundTrip() {
      TableMetadata oldMeta = TableMetadata.buildFrom(baseMetadata())
          .setStatistics(stats(1L, "a", 2))
          .setStatistics(stats(2L, "b", 1))
          .setPartitionStatistics(partitionStats(2L))
          .discardChanges().build();
      TableMetadata newMeta = TableMetadata.buildFrom(oldMeta)
          .setStatistics(stats(1L, "a2", 3))
          .removeStatistics(2L)
          .setStatistics(stats(3L, "c", 1))
          .removePartitionStatistics(2L)
          .setPartitionStatistics(partitionStats(3L))
          .discardChanges().build();

      List<InlineDeltaCodec.DeltaUpdate> delta =
          InlineDeltaCodec.computeDelta(oldMeta, newMeta, "");
      assertThat(delta).extracting(u -> u.getClass().getSimpleName()).containsExactlyInAnyOrder(
          "SetStatisticsUpdate", "SetStatisticsUpdate", "SetPartitionStatisticsUpdate",
          "RemoveStatisticsUpdate", "RemovePartitionStatisticsUpdate");
      byte[] encoded = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS);
      TableMetadata applied =
          InlineDeltaCodec.applyUpdates(oldMeta, InlineDeltaCodec.decodeDelta(encoded).updates);

      assertThat(applied.statisticsFiles()).containsExactlyElementsOf(newMeta.statisticsFiles());
      assertThat(applied.partitionStatisticsFiles())
          .containsExactlyElementsOf(newMeta.partitionStatisticsFiles());
      assertThat(InlineDeltaCodec.computeDelta(newMeta, applied, "")).isNull();
    }
  }

  // ============================================================
  // InlineManifestTableOperations tests
  // ============================================================

  @Nested
  class InlineManifestTableOpsTests {

    @Test
    void isInstanceOfManifestListSink() {
      var ops = new FileIOCatalog.InlineManifestTableOperations(
          org.apache.iceberg.catalog.TableIdentifier.of("db", "tbl"),
          null, null,
          new FileIOCatalog.InlineSettings(
              true, true, false, InlineMetadataCodecs.JSON_GZIP, InlineDeltaCodec.APPEND_LIMIT),
          new LogCatalog.InlineSnapshots(), null, null);
      assertThat(ops).isInstanceOf(org.apache.iceberg.ManifestListSink.class);
    }

    @Test
    void configValidationRejectsManifestsWithoutInline() {
      org.assertj.core.api.Assertions.assertThatThrownBy(() -> {
        FileIOCatalog catalog = new FileIOCatalog();
        Map<String, String> props = new java.util.HashMap<>();
        props.put("fileio.catalog.inline", "false");
        props.put("fileio.catalog.inline.manifests", "true");
        props.put(org.apache.iceberg.CatalogProperties.WAREHOUSE_LOCATION, "mem:///wh");
        catalog.initialize("test", props);
      }).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("fileio.catalog.inline.manifests=true requires");
    }
  }

  // ============================================================
  // Delta replay with ML updates tests
  // ============================================================

  @Nested
  class DeltaReplayTests {
    private static final String PATH_PREFIX = "s3://bucket/db/tbl/metadata/";

    /**
     * §3.3/§2.4: A delta containing AddSnapshotUpdate + AddManifestUpdate must
     * survive encode → decode → apply. The manifest must appear in the catalog
     * builder's manifest pool after application.
     */
    @Test
    void applyDeltaWithAddSnapshotAndManifests() {
      org.apache.iceberg.ManifestFile mf = new TestProtoActions.TestManifestFile(
          PATH_PREFIX + "aaa-m0.avro", 2048L, 0,
          org.apache.iceberg.ManifestContent.DATA,
          1L, 1L, 500L,
          10, 0, 0, 100L, 0L, 0L,
          null, null, null);

      // Build a delta with AddSnapshot + AddManifest
      List<InlineDeltaCodec.DeltaUpdate> delta = new java.util.ArrayList<>();
      delta.add(new InlineDeltaCodec.AddSnapshotUpdate(
          500L, "", Map.of("operation", "append"),
          1000L, 0, 100L));
      InlineDeltaCodec.attachManifestDelta(
          delta, 500L, List.of(mf), List.of(), PATH_PREFIX);

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS);

      // Set up a catalog builder with an inline table (gzip-encoded base bytes)
      byte[] baseMeta = metadataBytes(baseMetadata());
      CatalogState.Builder builder = CatalogState.builder();
      builder.addNamespace(0, 0, "", 1);
      builder.addNamespace(1, 0, "db", 1);
      builder.setNextNamespaceId(2);
      builder.setNextTableId(2);
      builder.addInlineTable(1, 1, "tbl", 1, baseMeta,
          InlineMetadataCodecs.TAG_JSON_GZIP, PATH_PREFIX);

      // Apply the delta — routes ML updates to the catalog builder
      byte[] updatedMeta = InlineDeltaCodec.applyDeltaWithManifests(
          baseMeta, InlineMetadataCodecs.JSON_GZIP, deltaBytes, builder, 1);

      // The manifest pool should have the manifest
      assertThat(builder.hasManifestPool(1)).isTrue();
      // The snapshot refs should have the manifest path
      List<String> refs = builder.snapshotManifestPaths(1, 500L);
      assertThat(refs).hasSize(1);
      assertThat(refs.get(0)).isEqualTo(mf.path());

      // The updated metadata should parse and contain the new snapshot
      assertThat(updatedMeta).isNotNull();
      org.apache.iceberg.TableMetadata updated = parseMetadataBytes(updatedMeta);
      assertThat(updated.snapshots()).hasSize(1);
      assertThat(updated.snapshots().get(0).snapshotId()).isEqualTo(500L);
    }

    /** Verify AddSnapshot + SetSnapshotRef results in a table with currentSnapshot set. */
    @Test
    void applyDeltaWithSnapshotRefSetsCurrentSnapshot() {
      List<InlineDeltaCodec.DeltaUpdate> delta = new java.util.ArrayList<>();
      delta.add(new InlineDeltaCodec.AddSnapshotUpdate(
          500L, "", Map.of("operation", "append"),
          1000L, 0, 100L));
      delta.add(new InlineDeltaCodec.SetSnapshotRefUpdate(
          "main", 500L, "branch", 0, 0L, 0L));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS);

      byte[] baseMeta = metadataBytes(baseMetadata());
      CatalogState.Builder builder = CatalogState.builder();
      builder.addNamespace(0, 0, "", 1);
      builder.addNamespace(1, 0, "db", 1);
      builder.setNextNamespaceId(2);
      builder.setNextTableId(2);
      builder.addInlineTable(1, 1, "tbl", 1, baseMeta,
          InlineMetadataCodecs.TAG_JSON_GZIP, "");

      byte[] updatedMeta = InlineDeltaCodec.applyDeltaWithManifests(
          baseMeta, InlineMetadataCodecs.JSON_GZIP, deltaBytes, builder, 1);

      org.apache.iceberg.TableMetadata updated = parseMetadataBytes(updatedMeta);
      assertThat(updated.snapshots()).as("should have 1 snapshot").hasSize(1);
      assertThat(updated.currentSnapshot()).as("currentSnapshot should be set").isNotNull();
      assertThat(updated.currentSnapshot().snapshotId()).isEqualTo(500L);
    }

    /** §1.3/§2.5: Optional parentSnapshotId / firstRowId / keyId round-trip. */
    @Test
    void addSnapshotWithParentKeyIdFirstRowId() {
      // Construct with all three optional fields populated
      InlineDeltaCodec.AddSnapshotUpdate orig =
          new InlineDeltaCodec.AddSnapshotUpdate(
              500L, "", Map.of("operation", "append"),
              1000L, 0, 100L,
              /* parentSnapshotId */ 999L,
              /* firstRowId */ 42L,
              /* keyId */ "key-abc-123");

      List<InlineDeltaCodec.DeltaUpdate> delta = List.of(orig);
      byte[] bytes = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS, baseMetadata());
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(bytes).updates;

      assertThat(decoded).hasSize(1);
      InlineDeltaCodec.AddSnapshotUpdate d =
          (InlineDeltaCodec.AddSnapshotUpdate) decoded.get(0);
      assertThat(d.snapshotId).isEqualTo(500L);
      assertThat(d.parentSnapshotId).isEqualTo(999L);
      assertThat(d.firstRowId).isEqualTo(42L);
      assertThat(d.keyId).isEqualTo("key-abc-123");
    }

    /** Back-compat: old-style AddSnapshotUpdate (no optional fields) still round-trips. */
    @Test
    void addSnapshotBackCompatNoOptionalFields() {
      InlineDeltaCodec.AddSnapshotUpdate orig =
          new InlineDeltaCodec.AddSnapshotUpdate(
              500L, "", Map.of("operation", "append"),
              1000L, 0, 100L);  // back-compat constructor

      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(orig), TestInlineDelta.TEST_TS);
      InlineDeltaCodec.AddSnapshotUpdate d =
          (InlineDeltaCodec.AddSnapshotUpdate) InlineDeltaCodec.decodeDelta(bytes).updates.get(0);

      assertThat(d.parentSnapshotId).isNull();
      assertThat(d.firstRowId).isNull();
      assertThat(d.keyId).isNull();
    }

    /**
     * Reconstruction round-trip: optional snapshot fields ({@code addedRows},
     * {@code firstRowId}, {@code keyId}) survive the full
     * {@code encodeDelta} → {@code decodeDelta} → {@code applyTo} chain, not
     * just the wire codec. The hand-rolled JSON in {@link
     * InlineDeltaCodec.AddSnapshotUpdate#applyTo(TableMetadata, String)} has
     * been the historical gap — earlier versions silently dropped
     * {@code addedRows} on replay because the JSON-emit branch was empty.
     */
    @Test
    void addSnapshotOptionalFieldsReconstructThroughApplyTo() {
      InlineDeltaCodec.AddSnapshotUpdate orig =
          new InlineDeltaCodec.AddSnapshotUpdate(
              500L, "", Map.of("operation", "append"),
              0L, 0, /* addedRows */ 12345L,
              /* parentSnapshotId */ null,
              /* firstRowId */ 42L,
              /* keyId */ "key-abc-123");

      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(orig), TestInlineDelta.TEST_TS);
      InlineDeltaCodec.AddSnapshotUpdate decoded =
          (InlineDeltaCodec.AddSnapshotUpdate)
              InlineDeltaCodec.decodeDelta(bytes).updates.get(0);

      // Apply through to a real Snapshot via TableMetadata
      TableMetadata applied = decoded.applyTo(baseMetadata(), "");
      org.apache.iceberg.Snapshot snap = applied.snapshot(500L);
      assertThat(snap).isNotNull();
      assertThat(snap.addedRows())
          .as("added-rows must survive reconstruction (was the addedRows-dropped bug)")
          .isEqualTo(12345L);
      assertThat(snap.firstRowId()).isEqualTo(42L);
      assertThat(snap.keyId()).isEqualTo("key-abc-123");
    }

    /** §1.3 A: AddSnapshotUpdate with explicit parentSnapshotId overrides base.currentSnapshot(). */
    @Test
    void applyToUsesExplicitParentSnapshotId() {
      // Base has one snapshot; we add a new snapshot whose explicit parent is a
      // historical snapshot (not the current one — simulates branch/cherry-pick).
      TableMetadata base = baseMetadata();
      // First add an "original" snapshot to have a non-null currentSnapshot
      InlineDeltaCodec.AddSnapshotUpdate first = new InlineDeltaCodec.AddSnapshotUpdate(
          100L, "", Map.of("operation", "append"), 1000L, 0, 0);
      TableMetadata withFirst = first.applyTo(base, "");

      // Now add a second with explicit parent = 100 (same as current in this trivial case)
      InlineDeltaCodec.AddSnapshotUpdate second = new InlineDeltaCodec.AddSnapshotUpdate(
          200L, "", Map.of("operation", "append"),
          1000L, 0, /* addedRows */ null,
          /* parent */ 100L, /* firstRowId */ null, /* keyId */ null);
      TableMetadata withSecond = second.applyTo(withFirst, "");

      assertThat(withSecond.snapshot(200L).parentId()).isEqualTo(100L);
    }

    /**
     * §2.1: applyDeltaWithManifests must detect mis-ordered deltas (AddManifest
     * before AddSnapshot for the same snapshot id) and fail loudly. Manifest
     * carry-forward can't work when the snapshot isn't yet in the current
     * metadata.
     */
    @Test
    void misorderedDeltaFailsLoudly() {
      String prefix = "s3://bucket/db/tbl/metadata/";
      org.apache.iceberg.ManifestFile mf = new TestProtoActions.TestManifestFile(
          prefix + "x-m0.avro", 1024L, 0,
          org.apache.iceberg.ManifestContent.DATA,
          1L, 1L, 500L, 1, 0, 0, 1L, 0L, 0L, null, null, null);

      // Manually construct mis-ordered delta: AddManifest BEFORE AddSnapshot
      List<InlineDeltaCodec.DeltaUpdate> delta = new java.util.ArrayList<>();
      InlineDeltaCodec.attachManifestDelta(
          delta, 500L, List.of(mf), List.of(), prefix);
      delta.add(new InlineDeltaCodec.AddSnapshotUpdate(
          500L, "", Map.of("operation", "append"),
          1000L, 0, 100L));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS);
      byte[] baseMeta = metadataBytes(baseMetadata());
      CatalogState.Builder builder = CatalogState.builder();
      builder.addNamespace(0, 0, "", 1);
      builder.addNamespace(1, 0, "db", 1);
      builder.setNextNamespaceId(2);
      builder.setNextTableId(2);
      builder.addInlineTable(1, 1, "tbl", 1, baseMeta,
          InlineMetadataCodecs.TAG_JSON_GZIP, prefix);

      org.assertj.core.api.Assertions.assertThatThrownBy(() ->
          InlineDeltaCodec.applyDeltaWithManifests(
              baseMeta, InlineMetadataCodecs.JSON_GZIP, deltaBytes, builder, 1))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("violates delta ordering invariant");
    }
  }

  // ============================================================
  // Manifest list delta tests
  // ============================================================

  @Nested
  class ManifestDeltaTests {

    private static final String PATH_PREFIX = "s3://bucket/db/tbl/metadata/";

    @Test
    void addManifestRoundtrip() {
      org.apache.iceberg.ManifestFile mf = new TestProtoActions.TestManifestFile(
          PATH_PREFIX + "aaa-m0.avro", 2048L, 0,
          org.apache.iceberg.ManifestContent.DATA,
          5L, 5L, 100L,
          10, 0, 0, 100L, 0L, 0L,
          null, null, null);

      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.AddManifestUpdate(100L, mf, PATH_PREFIX));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(deltaBytes).updates;

      assertThat(decoded).hasSize(1);
      assertThat(decoded.get(0)).isInstanceOf(InlineDeltaCodec.AddManifestUpdate.class);
      InlineDeltaCodec.AddManifestUpdate add =
          (InlineDeltaCodec.AddManifestUpdate) decoded.get(0);
      assertThat(add.snapshotId).isEqualTo(100L);
      assertThat(add.manifest.length()).isEqualTo(2048L);
      assertThat(add.manifest.addedFilesCount()).isEqualTo(10);
      assertThat(add.manifest.addedRowsCount()).isEqualTo(100L);
    }

    @Test
    void removeManifestRoundtrip() {
      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.RemoveManifestUpdate(200L, "bbb-m0.avro"));

      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(deltaBytes).updates;

      assertThat(decoded).hasSize(1);
      assertThat(decoded.get(0)).isInstanceOf(InlineDeltaCodec.RemoveManifestUpdate.class);
      InlineDeltaCodec.RemoveManifestUpdate rm =
          (InlineDeltaCodec.RemoveManifestUpdate) decoded.get(0);
      assertThat(rm.snapshotId).isEqualTo(200L);
      assertThat(rm.manifestPathSuffix).isEqualTo("bbb-m0.avro");
    }

    @Test
    void fastAppendDelta() {
      // FastAppend: 1 add, 0 removes
      org.apache.iceberg.ManifestFile newManifest = new TestProtoActions.TestManifestFile(
          PATH_PREFIX + "new-m0.avro", 1024L, 0,
          org.apache.iceberg.ManifestContent.DATA,
          3L, 3L, 300L,
          5, 0, 0, 50L, 0L, 0L,
          null, null, null);

      List<InlineDeltaCodec.DeltaUpdate> delta = new java.util.ArrayList<>();
      InlineDeltaCodec.attachManifestDelta(
          delta, 300L,
          List.of(newManifest), List.of(), PATH_PREFIX);

      assertThat(delta).hasSize(1);
      assertThat(delta.get(0)).isInstanceOf(InlineDeltaCodec.AddManifestUpdate.class);

      // Round-trip
      byte[] encoded = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(encoded).updates;
      assertThat(decoded).hasSize(1);
    }

    @Test
    void deleteDelta() {
      // Delete: 1 add (rewritten manifest) + 1 remove (original)
      org.apache.iceberg.ManifestFile rewritten = new TestProtoActions.TestManifestFile(
          PATH_PREFIX + "rewritten-m0.avro", 2048L, 0,
          org.apache.iceberg.ManifestContent.DATA,
          4L, 1L, 400L,
          5, 85, 10, 50L, 850L, 100L,
          null, null, null);

      List<InlineDeltaCodec.DeltaUpdate> delta = new java.util.ArrayList<>();
      InlineDeltaCodec.attachManifestDelta(
          delta, 400L,
          List.of(rewritten),
          List.of(PATH_PREFIX + "original-m0.avro"),
          PATH_PREFIX);

      assertThat(delta).hasSize(2);
      assertThat(delta.get(0)).isInstanceOf(InlineDeltaCodec.AddManifestUpdate.class);
      assertThat(delta.get(1)).isInstanceOf(InlineDeltaCodec.RemoveManifestUpdate.class);

      InlineDeltaCodec.RemoveManifestUpdate rm =
          (InlineDeltaCodec.RemoveManifestUpdate) delta.get(1);
      assertThat(rm.manifestPathSuffix).isEqualTo("original-m0.avro");
    }

    /** §3.1: computeDelta must handle null manifestListLocation (InlineSnapshot). */
    @Test
    void computeDeltaHandlesNullManifestListLocation() {
      TableMetadata base = baseMetadata();

      // Construct metadata with an InlineSnapshot (manifestListLocation == null)
      org.apache.iceberg.ManifestFile mf = new TestProtoActions.TestManifestFile(
          "s3://bucket/m0.avro", 1024, 0, org.apache.iceberg.ManifestContent.DATA,
          1, 1, 99L, 5, 0, 0, 50L, 0L, 0L, null, null, null);
      org.apache.iceberg.Snapshot inlineSnap = new org.apache.iceberg.InlineSnapshot(
          1L, 99L, null, System.currentTimeMillis(), "append",
          Map.of("operation", "append"), base.currentSchemaId(), null, null, null,
          List.of(mf));
      TableMetadata newMeta = TableMetadata.buildFrom(base)
          .addSnapshot(inlineSnap)
          .discardChanges()
          .build();

      // computeDelta must not throw NPE
      List<InlineDeltaCodec.DeltaUpdate> delta =
          InlineDeltaCodec.computeDelta(base, newMeta, "s3://bucket/");
      assertThat(delta).isNotEmpty();
      // The AddSnapshotUpdate should have an empty-string suffix (no Avro file)
      InlineDeltaCodec.AddSnapshotUpdate addSnap = delta.stream()
          .filter(u -> u instanceof InlineDeltaCodec.AddSnapshotUpdate)
          .map(u -> (InlineDeltaCodec.AddSnapshotUpdate) u)
          .findFirst()
          .orElseThrow();
      assertThat(addSnap.manifestListSuffix).isEqualTo("");
    }

    @Test
    void mixedTmAndMlDelta() {
      // A typical data commit delta: AddSnapshot + SetSnapshotRef + AddManifest
      org.apache.iceberg.ManifestFile mf = new TestProtoActions.TestManifestFile(
          PATH_PREFIX + "xyz-m0.avro", 4096L, 0,
          org.apache.iceberg.ManifestContent.DATA,
          1L, 1L, 500L,
          20, 0, 0, 200L, 0L, 0L,
          null, null, null);

      List<InlineDeltaCodec.DeltaUpdate> delta = new java.util.ArrayList<>();
      delta.add(new InlineDeltaCodec.AddSnapshotUpdate(
          500L, "snap-500.avro", Map.of("operation", "append"),
          1000L, 0, 200L));
      delta.add(new InlineDeltaCodec.SetSnapshotRefUpdate(
          "main", 500L, "branch", 0, 0L, 0L));
      InlineDeltaCodec.attachManifestDelta(
          delta, 500L, List.of(mf), List.of(), PATH_PREFIX);

      assertThat(delta).hasSize(3);

      // Round-trip all together
      byte[] encoded = InlineDeltaCodec.encodeDelta(delta, TestInlineDelta.TEST_TS);
      List<InlineDeltaCodec.DeltaUpdate> decoded = InlineDeltaCodec.decodeDelta(encoded).updates;
      assertThat(decoded).hasSize(3);
      assertThat(decoded.get(0)).isInstanceOf(InlineDeltaCodec.AddSnapshotUpdate.class);
      assertThat(decoded.get(1)).isInstanceOf(InlineDeltaCodec.SetSnapshotRefUpdate.class);
      assertThat(decoded.get(2)).isInstanceOf(InlineDeltaCodec.AddManifestUpdate.class);
    }
  }

  /**
   * The whole point of threading {@code last_updated_ms} through the wire and
   * post-processing the JSON is determinism: replaying the same delta against
   * the same base must produce byte-identical output, otherwise
   * {@code BaseMetastoreTableOperations}' metadata-location cache check sees
   * every refresh as a new version and {@code BaseTransaction} hits "Table
   * metadata refresh is required". These tests assert that property directly.
   */
  @Nested
  class ReplayDeterminismTests {

    /** Replays {@code deltaBytes} on gzip-encoded {@code baseBytes} as the catalog does. */
    private byte[] replay(byte[] baseBytes, byte[] deltaBytes) {
      CatalogState.Builder catalog =
          CatalogState.builder()
              .addInlineTable(
                  1, 0, "t", 1, baseBytes, InlineMetadataCodecs.TAG_JSON_GZIP, "");
      return InlineDeltaCodec.applyDeltaWithManifests(
          baseBytes, InlineMetadataCodecs.JSON_GZIP, deltaBytes, catalog, 1);
    }

    /**
     * Property-only delta: no AddSnapshot, no setRef. Exercises
     * {@code Builder.build()}'s wall-clock fallback path (TableMetadata.java line
     * 1568) — the writer's {@code last-updated-ms} from the delta must override it.
     */
    @Test
    void propertyOnlyDeltaCarriesWriterTimestamp() {
      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetPropertiesUpdate(
              Map.of("write.format.default", "parquet"), Set.of()));
      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      byte[] baseBytes = metadataBytes(baseMetadata());

      byte[] r1 = replay(baseBytes, deltaBytes);
      TableMetadata m1 = parseMetadataBytes(r1);
      assertThat(m1.lastUpdatedMillis())
          .as("top-level last-updated-ms must equal the writer's value")
          .isEqualTo(TestInlineDelta.TEST_TS);
      assertThat(m1.properties()).containsEntry("write.format.default", "parquet");
    }

    /**
     * Replay determinism: the same delta against the same base must produce a
     * {@link TableMetadata} with the same field values across reads.
     * {@code Builder.setLastUpdatedMillis} pinned from delta field 2 makes
     * snapshot-log timestamps and the top-level field deterministic, even when
     * the delta has no AddSnapshot to side-effect the builder.
     */
    @Test
    void deltaWithSetRefIsDeterministicAcrossReplays() {
      // Build a base that already has a snapshot, so SetSnapshotRef on MAIN_BRANCH
      // hits the setRef→snapshotLog.add path (TableMetadata.java line 1327)
      // without an AddSnapshot in the same delta.
      InlineDeltaCodec.AddSnapshotUpdate addSnap = new InlineDeltaCodec.AddSnapshotUpdate(
          100L, "", Map.of("operation", "append"), 0L, 0, 0);
      TableMetadata base = addSnap.applyTo(baseMetadata(), "");

      // Delta: just move main to snapshot 100. No AddSnapshot in this delta.
      List<InlineDeltaCodec.DeltaUpdate> updates = List.of(
          new InlineDeltaCodec.SetSnapshotRefUpdate("main", 100L, "branch", 0, 0, 0));
      byte[] deltaBytes = InlineDeltaCodec.encodeDelta(updates, TestInlineDelta.TEST_TS);
      byte[] baseBytes = metadataBytes(base);

      byte[] r1 = replay(baseBytes, deltaBytes);
      byte[] r2 = replay(baseBytes, deltaBytes);
      TableMetadata m1 = parseMetadataBytes(r1);
      TableMetadata m2 = parseMetadataBytes(r2);

      assertThat(m1.lastUpdatedMillis()).isEqualTo(TestInlineDelta.TEST_TS);
      assertThat(m2.lastUpdatedMillis()).isEqualTo(TestInlineDelta.TEST_TS);
      assertThat(m1.snapshotLog()).hasSize(m2.snapshotLog().size());
      for (int i = 0; i < m1.snapshotLog().size(); i++) {
        assertThat(m1.snapshotLog().get(i).timestampMillis())
            .isEqualTo(m2.snapshotLog().get(i).timestampMillis());
      }
    }
  }

  /** {@link InlineDeltaCodec#addedToLog}: from the tail where it can, as the whole log says. */
  @Nested
  class SnapshotLogFromItsTail {
    private final List<org.apache.iceberg.HistoryEntry> old = new java.util.ArrayList<>();
    // the snapshots the commits here add: none the base's log names (0-19)
    private final java.util.function.LongPredicate adds = id -> id >= 100;

    SnapshotLogFromItsTail() {
      for (int i = 0; i < 20; i++) {
        old.add(new Entry(1000L + i, i));
      }
    }

    private List<org.apache.iceberg.HistoryEntry> whole(
        List<org.apache.iceberg.HistoryEntry> log) {
      Set<org.apache.iceberg.HistoryEntry> held = new java.util.HashSet<>(old);
      List<org.apache.iceberg.HistoryEntry> added = new java.util.ArrayList<>();
      for (org.apache.iceberg.HistoryEntry entry : log) {
        if (!held.contains(entry)) {
          added.add(entry);
        }
      }
      return added;
    }

    private void assertAdded(List<org.apache.iceberg.HistoryEntry> log) {
      assertThat(InlineDeltaCodec.addedToLog(old, log, adds)).isEqualTo(whole(log));
    }

    @Test
    void aWriterKeepsTheBaseEntriesAndAppends() {
      List<org.apache.iceberg.HistoryEntry> log = new java.util.ArrayList<>(old);
      log.add(new Entry(2000L, 100));
      assertThat(InlineDeltaCodec.addedToLog(old, log, adds))
          .containsExactly(new Entry(2000L, 100));
      // an expiry dropped the oldest entries, the rest the same objects
      List<org.apache.iceberg.HistoryEntry> trimmed = new java.util.ArrayList<>(old.subList(5, 20));
      trimmed.add(new Entry(2000L, 100));
      assertAdded(trimmed);
      // nothing added
      assertAdded(new java.util.ArrayList<>(old));
      assertAdded(new java.util.ArrayList<>(old.subList(3, 20)));
    }

    @Test
    void anEntryAfterTheRunEqualToAnOldOneIsNotAdded() {
      List<org.apache.iceberg.HistoryEntry> log = new java.util.ArrayList<>(old);
      log.add(new Entry(1003L, 3)); // equal to an old entry, another object
      log.add(new Entry(2000L, 100));
      assertAdded(log);
      assertThat(InlineDeltaCodec.addedToLog(old, log, adds))
          .containsExactly(new Entry(2000L, 100));
    }

    /**
     * Main moved back onto a snapshot the base holds (a rollback, a ref set onto an older
     * snapshot) is logged anew at the commit's time, unless the base logged that snapshot at that
     * time: such an entry is looked for in the base, by equality, wherever the base holds it.
     */
    @Test
    void mainMovedBackOntoAnOlderSnapshotIsLookedForInTheBase() {
      List<org.apache.iceberg.HistoryEntry> rolledBack = new java.util.ArrayList<>(old);
      rolledBack.add(new Entry(2000L, 7));
      assertAdded(rolledBack);
      assertThat(InlineDeltaCodec.addedToLog(old, rolledBack, adds))
          .containsExactly(new Entry(2000L, 7));
      // the base's own entry for snapshot 2, far from its tail, again: not added
      List<org.apache.iceberg.HistoryEntry> again = new java.util.ArrayList<>(old);
      again.add(new Entry(1002L, 2));
      assertAdded(again);
      assertThat(InlineDeltaCodec.addedToLog(old, again, adds)).isEmpty();
      // a new snapshot, then main moved back onto the base's, then onto its earliest at its time
      List<org.apache.iceberg.HistoryEntry> both = new java.util.ArrayList<>(old);
      both.add(new Entry(2000L, 100));
      both.add(new Entry(2001L, 19));
      both.add(new Entry(1000L, 0));
      assertAdded(both);
      assertThat(InlineDeltaCodec.addedToLog(old, both, adds))
          .containsExactly(new Entry(2000L, 100), new Entry(2001L, 19));
    }

    /**
     * An entry for a snapshot the commit adds is new without a look at the base: the base's log
     * names only snapshots its table holds. Only an entry for one it holds is looked for.
     */
    @Test
    void anEntryForASnapshotTheCommitAddsIsNotLookedFor() {
      int[] lookups = {0};
      List<org.apache.iceberg.HistoryEntry> base = new java.util.AbstractList<>() {
        @Override
        public org.apache.iceberg.HistoryEntry get(int index) {
          return old.get(index);
        }

        @Override
        public int size() {
          return old.size();
        }

        @Override
        public boolean contains(Object entry) {
          lookups[0] += 1;
          return super.contains(entry);
        }
      };
      List<org.apache.iceberg.HistoryEntry> log = new java.util.ArrayList<>(old);
      log.add(new Entry(2000L, 100));
      assertThat(InlineDeltaCodec.addedAfterRun(base, log, adds))
          .containsExactly(new Entry(2000L, 100));
      assertThat(lookups[0]).as("an added snapshot's entry looked for").isZero();
      log.add(new Entry(2001L, 7));
      assertThat(InlineDeltaCodec.addedAfterRun(base, log, adds))
          .containsExactly(new Entry(2000L, 100), new Entry(2001L, 7));
      assertThat(lookups[0]).as("a rollback's entry looked for").isEqualTo(1);
    }

    /**
     * What the tail takes as given: a base log naming a snapshot its table lacks (Iceberg's builder
     * and replay make none; a metadata file another writer wrote may hold one) can hold an entry
     * equal to the one of a commit that adds that snapshot. The tail counts it new, as replay logs
     * it; the whole comparison finds it. The replay check, which holds the two to agree, fails it.
     */
    @Test
    void aBaseLogNamingASnapshotTheCommitAddsIsOutsideWhatTheTailTakesAsGiven() {
      List<org.apache.iceberg.HistoryEntry> base = new java.util.ArrayList<>(old);
      base.add(new Entry(2000L, 100));
      base.add(new Entry(2001L, 19));
      List<org.apache.iceberg.HistoryEntry> log = new java.util.ArrayList<>(base);
      log.add(new Entry(2000L, 100));
      assertThat(InlineDeltaCodec.addedAfterRun(base, log, adds))
          .containsExactly(new Entry(2000L, 100));
      if (NativeDelta.CHECK) {
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> InlineDeltaCodec.addedToLog(base, log, adds))
            .isInstanceOf(org.intentlog.ReplayCheckError.class);
      }
    }

    /**
     * A commit that adds main's snapshot to a table its builder made from the base reads none of
     * the base's log entries, however many: Iceberg's builder appended the commit's log to the
     * base's (the fork's AppendedList), which says the run is the base's without a read.
     */
    @Test
    void aCommitAddingMainsSnapshotReadsNoEntryOfTheBasesLog() {
      for (int entries : new int[] {10, 10_000}) {
        CountingLog log = new CountingLog();
        List<org.apache.iceberg.Snapshot> snapshots = new java.util.ArrayList<>();
        for (int i = 0; i < entries; i++) {
          snapshots.add(snapshot(i, i == 0 ? null : (long) i - 1, 1000L + i));
          log.entries.add(org.apache.iceberg.InlineTableMetadata.snapshotLogEntry(1000L + i, i));
        }
        TableMetadata base = withLog(entries, snapshots, log);
        org.apache.iceberg.Snapshot next = snapshot(entries, entries - 1L, 1000L + entries);
        TableMetadata built = TableMetadata.buildFrom(base)
            .addSnapshot(next)
            .setBranchSnapshot(next.snapshotId(), org.apache.iceberg.SnapshotRef.MAIN_BRANCH)
            .build();
        SnapshotChange change = SnapshotChange.of(base, built);
        org.apache.iceberg.HistoryEntry logged =
            built.snapshotLog().get(built.snapshotLog().size() - 1);
        log.reads = 0;
        assertThat(InlineDeltaCodec.addedAfterRun(base.snapshotLog(), built.snapshotLog(),
            change::adds)).containsExactly(logged);
        assertThat(log.reads).as("entries read of a base log of %s", entries).isZero();
        assertThat(InlineDeltaCodec.addedToLog(base.snapshotLog(), built.snapshotLog(),
            change::adds)).containsExactly(logged);
      }
    }

    /**
     * What a commit through Iceberg's producers to an inline table judges: its builder appended
     * the log to the base's, which the catalog then holds as built, so the next commit's is too.
     */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_ML", "MEMLOG_TM"})
    void aCommitThroughIcebergsProducersExtendsItsBasesLog(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(new InMemoryAtomicFileIO(), "mem:///warehouse", "c",
          Map.of());
      org.apache.iceberg.catalog.TableIdentifier id =
          org.apache.iceberg.catalog.TableIdentifier.of("db", "t");
      catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
      org.apache.iceberg.Table table =
          catalog.createTable(id, baseMetadata().schema(), PartitionSpec.unpartitioned());
      org.apache.iceberg.TableOperations ops =
          ((org.apache.iceberg.HasTableOperations) table).operations();
      for (int i = 0; i < 6; i++) {
        TableMetadata before = ops.current();
        org.apache.iceberg.DataFile file =
            org.apache.iceberg.DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("mem:///warehouse/db/t/data/f" + i + ".parquet")
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build();
        switch (i % 3) {
          case 0:
            table.newFastAppend().appendFile(file).commit();
            break;
          case 1:
            table.newAppend().appendFile(file).commit();
            break;
          default:
            table.newOverwrite().addFile(file).commit();
        }
        TableMetadata after = ops.current();
        assertThat(after.snapshotLog()).hasSize(before.snapshotLog().size() + 1);
        assertThat(org.apache.iceberg.InlineTableMetadata.extendsLog(
            after.snapshotLog(), before.snapshotLog())).as("commit %s", i).isTrue();
      }
    }

    private org.apache.iceberg.Snapshot snapshot(long id, Long parentId, long timestampMillis) {
      return new org.apache.iceberg.InlineSnapshot(
          id + 1, id, parentId, timestampMillis, "append", Map.of("operation", "append"),
          baseMetadata().currentSchemaId(), null, null, null, List.of());
    }

    /** {@link #baseMetadata} with {@code snapshots}, the last current, and {@code log}. */
    private TableMetadata withLog(
        int entries, List<org.apache.iceberg.Snapshot> snapshots,
        List<org.apache.iceberg.HistoryEntry> log) {
      TableMetadata m = baseMetadata();
      long current = entries - 1L;
      return org.apache.iceberg.InlineTableMetadata.create(
          null, m.formatVersion(), m.uuid(), m.location(), entries, m.lastUpdatedMillis(),
          m.lastColumnId(), m.currentSchemaId(), m.schemas(), m.lastSchemaId(),
          m.defaultSpecId(), m.specs(), m.lastSpecId(), m.lastAssignedPartitionId(),
          m.defaultSortOrderId(), m.sortOrders(), m.properties(), current, snapshots, log,
          m.previousFiles(),
          Map.of(org.apache.iceberg.SnapshotRef.MAIN_BRANCH,
              org.apache.iceberg.SnapshotRef.branchBuilder(current).build()),
          m.statisticsFiles(), m.partitionStatisticsFiles(), m.nextRowId(),
          m.encryptionKeys());
    }

    @Test
    void aLogThatIsNotTheBasesRunIsComparedWhole() {
      // equal entries, other objects
      List<org.apache.iceberg.HistoryEntry> copies = new java.util.ArrayList<>();
      for (org.apache.iceberg.HistoryEntry entry : old) {
        copies.add(new Entry(entry.timestampMillis(), entry.snapshotId()));
      }
      copies.add(new Entry(2000L, 100));
      assertAdded(copies);
      // the base's last entry kept, an earlier one replaced
      List<org.apache.iceberg.HistoryEntry> replaced = new java.util.ArrayList<>(old);
      replaced.set(4, new Entry(1500L, 50));
      replaced.add(new Entry(2000L, 100));
      assertAdded(replaced);
      // many entries after the run
      List<org.apache.iceberg.HistoryEntry> many = new java.util.ArrayList<>(old);
      for (int i = 0; i < 20; i++) {
        many.add(new Entry(3000L + i, 200 + i));
      }
      assertAdded(many);
      // an empty base, and an empty log
      assertThat(InlineDeltaCodec.addedToLog(List.of(), many, adds)).isEqualTo(many);
      assertAdded(List.of());
    }
  }

  /** A snapshot log that counts the reads of its entries. */
  private static final class CountingLog
      extends java.util.AbstractList<org.apache.iceberg.HistoryEntry> {
    private final List<org.apache.iceberg.HistoryEntry> entries = new java.util.ArrayList<>();
    private int reads = 0;

    @Override
    public org.apache.iceberg.HistoryEntry get(int index) {
      reads += 1;
      return entries.get(index);
    }

    @Override
    public int size() {
      return entries.size();
    }
  }

  private record Entry(long timestampMillis, long snapshotId)
      implements org.apache.iceberg.HistoryEntry {}
}
