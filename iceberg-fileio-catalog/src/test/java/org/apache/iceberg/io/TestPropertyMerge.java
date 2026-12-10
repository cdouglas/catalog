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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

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
