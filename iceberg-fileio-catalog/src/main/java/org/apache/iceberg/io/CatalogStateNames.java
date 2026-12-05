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
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.iceberg.catalog.CatalogNames;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * The catalog's names as one read of its log holds them ({@link CatalogNames}): what a catalog
 * transaction checks the names it stages against ({@link LogCatalog#createTransaction}), so that
 * its checks read the catalog once, however many names it stages. Each answer is the one the
 * catalog's own call would give on the same state ({@code namespaceExists}, {@code tableExists},
 * {@code viewExists}, and the listings, in their order), but that a namespace the state lacks
 * lists nothing rather than throwing. Not thread-safe: a transaction is used from one thread at a
 * time.
 */
final class CatalogStateNames implements CatalogNames {
  private static final Comparator<TableIdentifier> IDENTIFIERS =
      Comparator.comparing(TableIdentifier::toString);
  private static final Comparator<Namespace> NAMESPACES = Comparator.comparing(Namespace::toString);

  private final CatalogState state;
  // Each namespace's tables, views and child namespaces, grouped the first time one is listed
  private Map<Namespace, List<TableIdentifier>> tables = null;
  private Map<Namespace, List<TableIdentifier>> views = null;
  private Map<Namespace, List<Namespace>> children = null;

  CatalogStateNames(CatalogState state) {
    this.state = state;
  }

  @Override
  public boolean namespaceExists(Namespace namespace) {
    return namespace.isEmpty() || state.containsNamespace(namespace);
  }

  @Override
  public List<Namespace> listNamespaces(Namespace namespace) {
    if (children == null) {
      List<Namespace> named = new ArrayList<>();
      for (Namespace child : state.namespaces()) {
        if (!child.isEmpty()) {
          named.add(child);
        }
      }
      children = grouped(named, CatalogMutation::parentOf, NAMESPACES);
    }
    return children.getOrDefault(namespace, List.of());
  }

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    if (tables == null) {
      tables = grouped(state.tables(), TableIdentifier::namespace, IDENTIFIERS);
    }
    return tables.getOrDefault(namespace, List.of());
  }

  @Override
  public List<TableIdentifier> listViews(Namespace namespace) {
    if (views == null) {
      views = grouped(state.views(), TableIdentifier::namespace, IDENTIFIERS);
    }
    return views.getOrDefault(namespace, List.of());
  }

  @Override
  public boolean tableExists(TableIdentifier identifier) {
    return state.containsTable(identifier);
  }

  @Override
  public boolean viewExists(TableIdentifier identifier) {
    return state.containsView(identifier);
  }

  /** {@code names} by {@code key}, each group in {@code order}, unmodifiable. */
  private static <K, T> Map<K, List<T>> grouped(
      Collection<T> names, Function<T, K> key, Comparator<T> order) {
    Map<K, List<T>> groups = new HashMap<>();
    for (T name : names) {
      groups.computeIfAbsent(key.apply(name), ignored -> new ArrayList<>()).add(name);
    }
    groups.replaceAll((group, members) -> {
      members.sort(order);
      return List.copyOf(members);
    });
    return groups;
  }
}
