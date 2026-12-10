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

import java.util.Map;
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
}
