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

import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;

/**
 * What a catalog that inlines and changes properties by key ({@code
 * fileio.catalog.property.merge}) does where the fork's {@code CatalogTransactionTests} has a view
 * change fail because the view changed since the transaction read it
 * ({@code aViewChangeFailsWhereTheViewChangedSince}): a transaction's change of an inline view's
 * properties alone goes as one, read at the version the transaction read (docs/SPEC.md "Property
 * Changes"), and lands past another writer's property change since, both keys standing, as
 * Iceberg's retry of the update and a REST server would commit it, with the transaction's other
 * changes. A pointer catalog sends the view's whole metadata, which applies only on that version,
 * and a versioned change applies only there too: the fork's case. Each FileIOCatalog suite of the
 * fork's transaction tests runs this one where its catalog inlines and merges by key, and
 * TestPropertyMerge on the local inline modes.
 */
public final class ViewPropertyTransactionCase {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  private ViewPropertyTransactionCase() {}

  public static void landsPastAnotherWritersChange(
      LogCatalog catalog, CatalogTransaction.IsolationLevel isolation) {
    Namespace ns = Namespace.of("ns");
    TableIdentifier table = TableIdentifier.of(ns, "a");
    TableIdentifier view = TableIdentifier.of(ns, "v");
    catalog.createNamespace(ns);
    catalog.createTable(table, SCHEMA);
    catalog
        .buildView(view)
        .withSchema(SCHEMA)
        .withDefaultNamespace(ns)
        .withQuery("spark", "SELECT * FROM a")
        .create();
    CatalogTransaction txn = catalog.createTransaction(isolation);
    txn.asViewCatalog().loadView(view).updateProperties().set("k", "tx").commit();
    txn.asCatalog().loadTable(table).updateProperties().set("t", "tx").commit();

    catalog.loadView(view).updateProperties().set("other", "1").commit();

    txn.commitTransaction();
    assertThat(catalog.loadView(view).properties())
        .containsEntry("k", "tx")
        .containsEntry("other", "1");
    assertThat(catalog.loadTable(table).properties()).containsEntry("t", "tx");
  }
}
