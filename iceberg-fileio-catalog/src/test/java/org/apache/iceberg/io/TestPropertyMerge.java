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

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.types.Types;
import org.intentlog.Replica;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A writer's setting for its property changes, versioned or by key ({@code
 * fileio.catalog.property.merge}; docs/SPEC.md "Property Changes").
 */
class TestPropertyMerge {

  @Nested
  class TheSetting {
    @Test
    void isVersionedByDefault() {
      assertThat(LogCatalogProperties.propertyMerge(Map.of())).isFalse();
      assertThat(LogCatalogProperties.propertyMerge(null)).isFalse();
      LogCatalog catalog = LocalCatalogMode.APPEND_TM.catalog(
          new InMemoryAtomicFileIO(), "mem:///warehouse", "c", Map.of());
      assertThat(catalog.propertyMerge()).isFalse();
    }

    @Test
    void trueMergesByKey() {
      assertThat(LogCatalogProperties.propertyMerge(
          Map.of(LogCatalogProperties.PROPERTY_MERGE, "true"))).isTrue();
      LogCatalog catalog = LocalCatalogMode.APPEND_TM.catalog(new InMemoryAtomicFileIO(),
          "mem:///warehouse", "c", Map.of(LogCatalogProperties.PROPERTY_MERGE, "true"));
      assertThat(catalog.propertyMerge()).isTrue();
    }

    @Test
    void anythingElseIsRefused() {
      assertThatThrownBy(() -> LogCatalogProperties.propertyMerge(
          Map.of(LogCatalogProperties.PROPERTY_MERGE, "yes")))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(LogCatalogProperties.PROPERTY_MERGE);
      assertThatThrownBy(() -> LocalCatalogMode.APPEND_TM.catalog(new InMemoryAtomicFileIO(),
          "mem:///warehouse", "c", Map.of(LogCatalogProperties.PROPERTY_MERGE, "1")))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  /** The value w3's driver sets its keys to: 20 characters. */
  static final String VALUE = "abcdefghijklmnopqrst";

  /** A record of {@code action} alone, as replay decodes it. */
  static ProtoCodec.Action roundTrip(ProtoCodec.Action action) {
    byte[] bytes =
        ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(action)));
    List<ProtoCodec.Action> decoded = ProtoCodec.decodeIntention(bytes).actions();
    assertThat(decoded).hasSize(1);
    return decoded.get(0);
  }

  /** The bytes of a record of {@code action} alone (the intention, without the log's envelope). */
  static int bytes(ProtoCodec.Action action) {
    return ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(action))).length;
  }

  /** Each record says the form it was sent in, which replay decodes. */
  @Nested
  class TheRecordForms {
    @Test
    void aNamespaceChangeSaysItsForm() {
      ProtoCodec.SetNamespacePropertyAction byKey =
          (ProtoCodec.SetNamespacePropertyAction) roundTrip(
              new ProtoCodec.SetNamespacePropertyAction(4, "k", "v"));
      assertThat(byKey.merge).isTrue();
      ProtoCodec.SetNamespacePropertyAction versioned =
          (ProtoCodec.SetNamespacePropertyAction) roundTrip(
              new ProtoCodec.SetNamespacePropertyAction(4, 7, "k", "v"));
      assertThat(versioned.merge).isFalse();
      assertThat(versioned.propertiesVersion).isEqualTo(7);
      assertThat(versioned.key).isEqualTo("k");
      assertThat(versioned.value).isEqualTo("v");

      ProtoCodec.RemoveNamespacePropertyAction removeByKey =
          (ProtoCodec.RemoveNamespacePropertyAction) roundTrip(
              new ProtoCodec.RemoveNamespacePropertyAction(4, "k"));
      assertThat(removeByKey.merge).isTrue();
      ProtoCodec.RemoveNamespacePropertyAction removeVersioned =
          (ProtoCodec.RemoveNamespacePropertyAction) roundTrip(
              new ProtoCodec.RemoveNamespacePropertyAction(-1, -1, "k"));
      assertThat(removeVersioned.merge).isFalse();
      assertThat(removeVersioned.propertiesVersion).isEqualTo(-1);
    }

    @Test
    void aVersionedNamespaceChangeWritesItsVersionEvenWhenZero() {
      ProtoCodec.Action atZero = new ProtoCodec.SetNamespacePropertyAction(4, 0, "k", "v");
      ProtoCodec.Action byKey = new ProtoCodec.SetNamespacePropertyAction(4, "k", "v");
      // the oneof's member, either way: properties_version 0 (10 00) or merge (2a 00)
      assertThat(hex(atZero)).contains("08041000");
      assertThat(hex(byKey)).contains("08042a00");
      assertThat(bytes(atZero)).isEqualTo(bytes(byKey));
    }

    @Test
    void aNamespaceChangeWithNeitherMemberReadsAsVersionZero() {
      // SetNamespaceProperty{namespace_id 4, key "k", value "v"} in an Action and an Intention
      byte[] set = {0x08, 0x04, 0x1a, 0x01, 'k', 0x22, 0x01, 'v'};
      byte[] action = concat(new byte[] {0x1a, (byte) set.length}, set);
      byte[] intention = concat(new byte[] {0x1a, (byte) action.length}, action);
      ProtoCodec.SetNamespacePropertyAction decoded =
          (ProtoCodec.SetNamespacePropertyAction)
              ProtoCodec.decodeIntention(intention).actions().get(0);
      assertThat(decoded.merge).isFalse();
      assertThat(decoded.propertiesVersion).isZero();
    }

    @Test
    void aViewChangeSaysItsFormByItsField() {
      ViewPropertyChange change = new ViewPropertyChange(Map.of("k", "v"), List.of("r"));
      ProtoCodec.UpdateViewAction byKey = (ProtoCodec.UpdateViewAction) roundTrip(
          ProtoCodec.UpdateViewAction.ofProperties(3, 5, change, true));
      ProtoCodec.UpdateViewAction versioned = (ProtoCodec.UpdateViewAction) roundTrip(
          ProtoCodec.UpdateViewAction.ofProperties(3, 5, change, false));
      assertThat(byKey.mergeProperties).isTrue();
      assertThat(versioned.mergeProperties).isFalse();
      for (ProtoCodec.UpdateViewAction decoded : List.of(byKey, versioned)) {
        assertThat(decoded.version).isEqualTo(5);
        assertThat(decoded.metadata).isNull();
        assertThat(decoded.properties.updated).isEqualTo(Map.of("k", "v"));
        assertThat(decoded.properties.removed).containsExactly("r");
      }
      // merged_properties = 6 (32), versioned_properties = 7 (3a): the same bytes but the tag
      String merged = hex(ProtoCodec.UpdateViewAction.ofProperties(3, 5, change, true));
      String atVersion = hex(ProtoCodec.UpdateViewAction.ofProperties(3, 5, change, false));
      assertThat(merged).contains("08031005" + "32");
      assertThat(atVersion).contains("08031005" + "3a");
      assertThat(atVersion.length()).isEqualTo(merged.length());
    }

    @Test
    void aTableDeltaSaysItsFormByItsUpdate() {
      InlineDeltaCodec.SetPropertiesUpdate versioned =
          new InlineDeltaCodec.SetPropertiesUpdate(Map.of("k", "v"), Set.of("r"));
      InlineDeltaCodec.SetPropertiesUpdate byKey =
          new InlineDeltaCodec.SetPropertiesUpdate(Map.of("k", "v"), Set.of("r"), true);
      byte[] versionedDelta = InlineDeltaCodec.encodeDelta(List.of(versioned), 1L);
      byte[] byKeyDelta = InlineDeltaCodec.encodeDelta(List.of(byKey), 1L);
      InlineDeltaCodec.SetPropertiesUpdate decodedVersioned = (InlineDeltaCodec.SetPropertiesUpdate)
          InlineDeltaCodec.decodeDelta(versionedDelta).updates.get(0);
      InlineDeltaCodec.SetPropertiesUpdate decodedByKey = (InlineDeltaCodec.SetPropertiesUpdate)
          InlineDeltaCodec.decodeDelta(byKeyDelta).updates.get(0);
      assertThat(decodedVersioned.merge).isFalse();
      assertThat(decodedByKey.merge).isTrue();
      assertThat(decodedByKey.updated).isEqualTo(Map.of("k", "v"));
      assertThat(decodedByKey.removed).containsExactly("r");
      // merged_properties = 21 takes a two-byte tag (aa 01), set_properties = 10 one (52)
      assertThat(byKeyDelta.length).isEqualTo(versionedDelta.length + 1);
    }

    @Test
    void aNamespacesPropertiesVersionIsKeptInTheCheckpoint() {
      CatalogState.Builder builder = CatalogState.builder();
      builder.addNamespace(0, 0, "", 1, 0);
      builder.addNamespace(1, 0, "ns", 1, 0);
      CatalogState state = builder.build();
      CatalogState.Builder next = state.toBuilder();
      new ProtoCodec.SetNamespacePropertyAction(1, 0, "a", "1").apply(next);
      new ProtoCodec.SetNamespacePropertyAction(1, "b", "2").apply(next);
      new ProtoCodec.RemoveNamespacePropertyAction(1, "a").apply(next);
      CatalogState changed = next.build();
      // each property change moves it, in either form; the children's version stays
      assertThat(changed.namespacePropertiesVersion(1)).isEqualTo(3);
      assertThat(changed.namespaceVersion(1)).isEqualTo(1);

      CatalogState.Builder decoded = CatalogState.builder();
      ProtoCodec.decodeCheckpointState(ProtoCodec.encodeCheckpointState(changed), decoded);
      assertThat(decoded.build().namespacePropertiesVersion(1)).isEqualTo(3);
      assertThat(decoded.build().namespacePropertiesVersion(0)).isZero();
    }
  }

  /**
   * Replay judges a table delta of properties alone by its form: versioned, by the properties (or
   * the version, where the encoding keeps no concern of them); by key, by the table itself.
   */
  @Nested
  class TheTableForms {
    private final TableIdentifier table = TableIdentifier.of("ns", "t");
    private final Schema schema =
        new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));

    /**
     * How a change of properties alone, in the form {@code merge} says, read before {@code since}
     * landed ("property" another change of properties alone, "rename" a rename away and back),
     * goes under {@code encoding}: "landed", or the reason replay rejected it for.
     */
    private String after(String since, String encoding, boolean merge) {
      LogCatalog w = LocalCatalogMode.APPEND_TM.catalog(new InMemoryAtomicFileIO(),
          "mem:///warehouse", "c", Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding));
      w.createNamespace(Namespace.of("ns"));
      w.createTable(table, schema);
      Replica<CatalogState> stale = w.log().read();
      if (since.equals("property")) {
        w.loadTable(table).updateProperties().set("k1", "a").commit();
      } else {
        TableIdentifier away = TableIdentifier.of("ns", "u");
        w.renameTable(table, away);
        w.renameTable(away, table);
      }
      byte[] delta = InlineDeltaCodec.encodeDelta(List.of(new InlineDeltaCodec.SetPropertiesUpdate(
          Map.of("k2", "b"), Set.of(), merge)), System.currentTimeMillis());
      try {
        new CatalogMutation(stale).updateTableInlineDelta(table, delta).commit(w.log());
        assertThat(w.loadTable(table).properties()).containsEntry("k2", "b");
        return "landed";
      } catch (CommitFailedException e) {
        return String.join(", ", w.log().counts().conflictReasons().keySet());
      }
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
      "concern-vector, concern: properties, landed",
      "partition-vector, concern: properties, landed",
      "manifest-window, concern: properties, landed",
      "blind-append, concern: properties, landed",
      "lamport-minus-properties, whole: touches properties, landed",
      "lamport, whole: lamport, whole: lamport"
    })
    void aChangeOfPropertiesAloneIsJudgedByItsForm(
        String encoding, String versioned, String byKey) {
      assertThat(after("property", encoding, false)).isEqualTo(versioned);
      assertThat(after("property", encoding, true)).isEqualTo(byKey);
    }

    /**
     * A change that sets a column's metrics mode reads the schema in either form, alone or with
     * other changes: Iceberg's update checks the key against the schema it applies to ({@code
     * MetricsConfig.validate}), which a column's rename since fails.
     */
    @ParameterizedTest(name = "{0}, by key {1}")
    @CsvSource({"false, false", "true, false", "false, true"})
    void aColumnsMetricsModeReadsTheSchema(boolean merge, boolean withLocation) {
      LogCatalog w = LocalCatalogMode.APPEND_TM.catalog(new InMemoryAtomicFileIO(),
          "mem:///warehouse", "c", Map.of());
      w.createNamespace(Namespace.of("ns"));
      w.createTable(table, schema);
      Replica<CatalogState> stale = w.log().read();
      w.loadTable(table).updateSchema().renameColumn("id", "key").commit();
      List<InlineDeltaCodec.DeltaUpdate> updates = new java.util.ArrayList<>();
      updates.add(new InlineDeltaCodec.SetPropertiesUpdate(
          Map.of(org.apache.iceberg.TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id", "full"),
          Set.of(), merge));
      if (withLocation) {
        updates.add(new InlineDeltaCodec.SetLocationUpdate("mem:///warehouse/ns/t2"));
      }
      byte[] delta = InlineDeltaCodec.encodeDelta(updates, System.currentTimeMillis());
      assertThatThrownBy(() ->
          new CatalogMutation(stale).updateTableInlineDelta(table, delta).commit(w.log()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(w.log().counts().conflictReasons()).containsOnlyKeys("concern: schema");
    }

    /** A rename since stamps the whole table, which both forms read. */
    @ParameterizedTest(name = "{0}")
    @CsvSource({"concern-vector", "lamport-minus-properties"})
    void aRenameSinceRejectsBothForms(String encoding) {
      assertThat(after("rename", encoding, false)).isNotEqualTo("landed");
      assertThat(after("rename", encoding, true)).isNotEqualTo("landed");
    }

    /**
     * A property change by key in a delta that changes more than properties, or beside a versioned
     * one, or in a pinned delta, is none a writer sends: it fails the read before the state is
     * judged.
     */
    @Test
    void aChangeByKeyNoWriterSendsFailsTheRead() {
      LogCatalog w = LocalCatalogMode.APPEND_TM.catalog(
          new InMemoryAtomicFileIO(), "mem:///warehouse", "c", Map.of());
      w.createNamespace(Namespace.of("ns"));
      w.createTable(table, schema);
      CatalogState state = w.log().read().state();
      int id = state.tableId(table);
      int version = state.tableVersion(id);
      InlineDeltaCodec.SetPropertiesUpdate byKey =
          new InlineDeltaCodec.SetPropertiesUpdate(Map.of("k", "v"), Set.of(), true);
      InlineDeltaCodec.SetPropertiesUpdate versioned =
          new InlineDeltaCodec.SetPropertiesUpdate(Map.of("j", "w"), Set.of(), false);
      List<List<InlineDeltaCodec.DeltaUpdate>> undefined = List.of(
          List.of(byKey, new InlineDeltaCodec.SetLocationUpdate("mem:///elsewhere")),
          List.of(byKey, versioned));
      for (List<InlineDeltaCodec.DeltaUpdate> updates : undefined) {
        ProtoCodec.Action action = ProtoCodec.UpdateTableInlineAction.delta(
            id, version, InlineDeltaCodec.encodeDelta(updates, System.currentTimeMillis()));
        assertThatThrownBy(() -> action.verify(state.toBuilder()))
            .as("%s", updates)
            .isInstanceOf(ProtoCodec.UndefinedValueException.class);
      }
      byte[] alone = InlineDeltaCodec.encodeDelta(List.of(byKey), System.currentTimeMillis());
      ProtoCodec.Action admitted = ProtoCodec.UpdateTableInlineAction.delta(id, version, alone);
      assertThat(admitted.verify(state.toBuilder())).isTrue();
      ProtoCodec.Action pinned = ProtoCodec.UpdateTableInlineAction.delta(id, version, alone)
          .pin();
      assertThatThrownBy(() -> pinned.verify(state.toBuilder()))
          .isInstanceOf(ProtoCodec.UndefinedValueException.class);
    }
  }

  /** Writers stage their changes of properties alone in their own form. */
  @Nested
  class TheWriters {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier table = TableIdentifier.of(ns, "t");
    private final TableIdentifier view = TableIdentifier.of(ns, "v");
    private final Schema schema =
        new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));

    private LogCatalog writer(LocalCatalogMode mode, boolean merge) {
      return mode.catalog(io, "mem:///warehouse", "c",
          Map.of(LogCatalogProperties.PROPERTY_MERGE, String.valueOf(merge)));
    }

    /** The actions of the catalog's last record. */
    private List<ProtoCodec.Action> lastRecord() {
      byte[] file;
      try (java.io.InputStream in = io.newInputFile("mem:///warehouse/catalog-c").newStream()) {
        file = in.readAllBytes();
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      List<ProtoCodec.Transaction> records = CatalogTestSupport.decodeRecords(file);
      return records.get(records.size() - 1).actions();
    }

    @ParameterizedTest(name = "by key {0}")
    @CsvSource({"false", "true"})
    void aNamespacesChangeGoesInItsWritersForm(boolean merge) {
      LogCatalog w = writer(LocalCatalogMode.APPEND, merge);
      w.createNamespace(ns, Map.of("k0", "v0"));
      ProtoCodec.SetNamespacePropertyAction created =
          (ProtoCodec.SetNamespacePropertyAction) lastRecord().get(1);
      assertThat(created.merge).isEqualTo(merge);
      if (!merge) {
        assertThat(created.propertiesVersion).as("a late-bound namespace's").isEqualTo(-1);
      }
      w.setProperties(ns, Map.of("k1", "v1"));
      w.removeProperties(ns, Set.of("k0"));
      ProtoCodec.RemoveNamespacePropertyAction removed =
          (ProtoCodec.RemoveNamespacePropertyAction) lastRecord().get(0);
      assertThat(removed.merge).isEqualTo(merge);
      if (!merge) {
        // the create's property, then the set: the properties' version the removal read
        assertThat(removed.propertiesVersion).isEqualTo(2);
      }
      assertThat(w.loadNamespaceMetadata(ns)).containsEntry("k1", "v1").doesNotContainKey("k0");
    }

    @ParameterizedTest(name = "by key {0}")
    @CsvSource({"false", "true"})
    void anInlineViewsChangeGoesAsItsKeysInItsWritersForm(boolean merge) {
      LogCatalog w = writer(LocalCatalogMode.APPEND_TM, merge);
      w.createNamespace(ns);
      w.buildView(view).withSchema(schema).withDefaultNamespace(ns)
          .withQuery("spark", "select 1").create();
      w.loadView(view).updateProperties().set("k", "v").commit();
      ProtoCodec.UpdateViewAction update = (ProtoCodec.UpdateViewAction) lastRecord().get(0);
      assertThat(update.metadata).isNull();
      assertThat(update.properties.updated).isEqualTo(Map.of("k", "v"));
      assertThat(update.mergeProperties).isEqualTo(merge);
      assertThat(w.loadView(view).properties()).containsEntry("k", "v");
    }

    @ParameterizedTest(name = "by key {0}")
    @CsvSource({"false", "true"})
    void aPointerWritersViewChangeGoesWhole(boolean merge) {
      LogCatalog w = writer(LocalCatalogMode.APPEND, merge);
      w.createNamespace(ns);
      w.buildView(view).withSchema(schema).withDefaultNamespace(ns)
          .withQuery("spark", "select 1").create();
      w.loadView(view).updateProperties().set("k", "v").commit();
      ProtoCodec.UpdateViewAction update = (ProtoCodec.UpdateViewAction) lastRecord().get(0);
      assertThat(update.properties).isNull();
      assertThat(update.metadata).isNotNull();
    }

    @ParameterizedTest(name = "by key {0}")
    @CsvSource({"false", "true"})
    void anInlineTablesChangeGoesInItsWritersForm(boolean merge) {
      LogCatalog w = writer(LocalCatalogMode.APPEND_TM, merge);
      w.createNamespace(ns);
      w.createTable(table, schema);
      w.loadTable(table).updateProperties().set("k", "v").commit();
      assertThat(setProperties(lastRecord()).merge).isEqualTo(merge);

      // with an append, a change of properties is versioned whatever the writer's setting
      org.apache.iceberg.Transaction txn = w.loadTable(table).newTransaction();
      txn.updateProperties().set("j", "w").commit();
      txn.newFastAppend().appendFile(org.apache.iceberg.DataFiles.builder(
              org.apache.iceberg.PartitionSpec.unpartitioned())
          .withPath("mem:///data/a.parquet").withFileSizeInBytes(1).withRecordCount(1)
          .build()).commit();
      txn.commitTransaction();
      assertThat(setProperties(lastRecord()).merge).isFalse();
      assertThat(w.loadTable(table).properties()).containsEntry("k", "v").containsEntry("j", "w");
    }

    /**
     * A replace that changes the properties of an empty inline table alone (its schema and spec
     * the same), which its writer pins as it pins every replace Iceberg commits once, goes
     * versioned whatever the writer's form: its delta restates the schema, spec and sort order
     * (LogCatalog's restateReplacement), so it is not of properties alone. A pinned delta by key
     * is a value no writer sends, which would fail every read of the catalog.
     */
    @ParameterizedTest(name = "by key {0}")
    @CsvSource({"false", "true"})
    void aReplaceOfPropertiesAloneGoesVersioned(boolean merge) {
      LogCatalog w = writer(LocalCatalogMode.APPEND_TM, merge);
      w.createNamespace(ns);
      w.createTable(table, schema);
      w.newReplaceTableTransaction(table, schema, org.apache.iceberg.PartitionSpec.unpartitioned(),
          Map.of("k", "v"), false).commitTransaction();

      assertThat(writer(LocalCatalogMode.APPEND_TM, false).loadTable(table).properties())
          .containsEntry("k", "v");
      ProtoCodec.UpdateTableInlineAction update =
          (ProtoCodec.UpdateTableInlineAction) lastRecord().get(0);
      assertThat(update.deltaBytes).as("a delta").isNotNull();
      assertThat(InlineDeltaCodec.decodeDelta(update.deltaBytes).updates)
          .noneMatch(u -> u instanceof InlineDeltaCodec.SetPropertiesUpdate
              && ((InlineDeltaCodec.SetPropertiesUpdate) u).merge);
    }

    /**
     * A catalog transaction's change of an inline view's properties alone: by key, it lands past
     * another writer's change since ({@link ViewPropertyTransactionCase}); versioned, it fails
     * there, as a whole update does.
     */
    @ParameterizedTest(name = "{0}, by key {1}, {2}")
    @CsvSource({"APPEND_TM, true, SNAPSHOT", "MEMLOG_TM, true, SERIALIZABLE",
        "AZLOG_TM, true, SNAPSHOT", "APPEND_TM, false, SNAPSHOT",
        "MEMLOG_TM, false, SERIALIZABLE"})
    void aTransactionsInlineViewChange(LocalCatalogMode mode, boolean merge,
        org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel isolation) {
      LogCatalog w = writer(mode, merge);
      if (merge) {
        ViewPropertyTransactionCase.landsPastAnotherWritersChange(w, isolation);
        return;
      }
      w.createNamespace(ns);
      w.buildView(view).withSchema(schema).withDefaultNamespace(ns)
          .withQuery("spark", "select 1").create();
      org.apache.iceberg.catalog.CatalogTransaction txn = w.createTransaction(isolation);
      txn.asViewCatalog().loadView(view).updateProperties().set("k", "tx").commit();
      w.loadView(view).updateProperties().set("other", "1").commit();

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThat(w.loadView(view).properties()).containsEntry("other", "1").doesNotContainKey("k");
    }

    private InlineDeltaCodec.SetPropertiesUpdate setProperties(List<ProtoCodec.Action> actions) {
      ProtoCodec.UpdateTableInlineAction update =
          (ProtoCodec.UpdateTableInlineAction) actions.get(0);
      assertThat(update.deltaBytes).as("a delta").isNotNull();
      return InlineDeltaCodec.decodeDelta(update.deltaBytes).updates.stream()
          .filter(InlineDeltaCodec.SetPropertiesUpdate.class::isInstance)
          .map(InlineDeltaCodec.SetPropertiesUpdate.class::cast)
          .findFirst().orElseThrow();
    }
  }

  static String hex(ProtoCodec.Action action) {
    StringBuilder hex = new StringBuilder();
    for (byte b : ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(action)))) {
      hex.append(String.format("%02x", b));
    }
    return hex.toString();
  }

  static byte[] concat(byte[] a, byte[] b) {
    byte[] out = java.util.Arrays.copyOf(a, a.length + b.length);
    System.arraycopy(b, 0, out, a.length, b.length);
    return out;
  }
}
