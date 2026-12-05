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

import java.util.List;
import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

/**
 * {@link CatalogStateNames}, a catalog transaction's names: each answer is the catalog's own on
 * the state it was made from, in the same order, but that a namespace the state lacks lists
 * nothing; and it keeps that state, whatever lands after.
 */
class TestCatalogStateNames {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  @Test
  void theNamesAnswerAsTheCatalogDoesOnTheirRead() {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog catalog = LocalCatalogMode.APPEND.catalog(io, "mem:///w", "c", Map.of());
    Namespace a = Namespace.of("a");
    Namespace ab = Namespace.of("a", "b");
    Namespace abc = Namespace.of("a", "b", "c");
    Namespace ad = Namespace.of("a", "d");
    Namespace e = Namespace.of("e");
    for (Namespace namespace : List.of(e, a, ab, abc, ad)) {
      catalog.createNamespace(namespace);
    }
    for (String name : List.of("t2", "t1", "t10")) {
      catalog.createTable(TableIdentifier.of(ab, name), SCHEMA);
    }
    catalog.createTable(TableIdentifier.of(a, "t"), SCHEMA);
    for (String name : List.of("v2", "v1")) {
      catalog.buildView(TableIdentifier.of(ab, name))
          .withSchema(SCHEMA)
          .withDefaultNamespace(ab)
          .withQuery("spark", "SELECT 1")
          .create();
    }

    CatalogStateNames names = new CatalogStateNames(catalog.log().read().state());
    for (Namespace namespace : List.of(Namespace.empty(), a, ab, abc, ad, e)) {
      assertThat(names.namespaceExists(namespace)).as("%s exists", namespace).isTrue();
      assertThat(names.listNamespaces(namespace)).as("namespaces in %s", namespace)
          .containsExactlyElementsOf(catalog.listNamespaces(namespace));
      assertThat(names.listTables(namespace)).as("tables in %s", namespace)
          .containsExactlyElementsOf(catalog.listTables(namespace));
      assertThat(names.listViews(namespace)).as("views in %s", namespace)
          .containsExactlyElementsOf(catalog.listViews(namespace));
    }
    assertThat(names.listNamespaces(a)).containsExactly(ab, ad);
    assertThat(names.listTables(ab)).extracting(TableIdentifier::name)
        .containsExactly("t1", "t10", "t2");
    assertThat(names.tableExists(TableIdentifier.of(ab, "t1"))).isTrue();
    assertThat(names.tableExists(TableIdentifier.of(ab, "v1"))).as("a view is no table").isFalse();
    assertThat(names.viewExists(TableIdentifier.of(ab, "v1"))).isTrue();
    assertThat(names.viewExists(TableIdentifier.of(ab, "t1"))).as("a table is no view").isFalse();

    // A namespace the state lacks: absent, and empty
    Namespace missing = Namespace.of("a", "missing");
    assertThat(names.namespaceExists(missing)).isFalse();
    assertThat(names.listNamespaces(missing)).isEmpty();
    assertThat(names.listTables(missing)).isEmpty();
    assertThat(names.listViews(missing)).isEmpty();
    assertThat(names.tableExists(TableIdentifier.of(missing, "t1"))).isFalse();

    // What lands after the read is not in the names
    catalog.createNamespace(missing);
    catalog.createTable(TableIdentifier.of(ab, "t3"), SCHEMA);
    catalog.dropTable(TableIdentifier.of(ab, "t1"));
    assertThat(names.namespaceExists(missing)).isFalse();
    assertThat(names.listNamespaces(a)).containsExactly(ab, ad);
    assertThat(names.tableExists(TableIdentifier.of(ab, "t3"))).isFalse();
    assertThat(names.tableExists(TableIdentifier.of(ab, "t1"))).isTrue();
    assertThat(names.listTables(ab)).extracting(TableIdentifier::name)
        .containsExactly("t1", "t10", "t2");
  }
}
