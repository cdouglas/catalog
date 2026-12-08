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

import java.util.Collection;
import java.util.List;
import java.util.TreeSet;
import org.apache.iceberg.TableMetadata;

/**
 * The highest schema id and partition spec id an inline table has, which no update of it lowers
 * (SPEC_TM.md, "The highest schema and spec ids"). Iceberg numbers a new schema or spec one past
 * the highest the table has, and its metadata records no highest ever assigned (errata D47 (no
 * schema id counter)), so a table that lost its highest would give the next schema or spec the lost
 * one's id: the id would name two schemas in the table's life, and inline manifest content, which
 * names the schema its header was written with by id, would regenerate from the other
 * (INLINE_MANIFESTS.md, MD9). The fork's builder never removes the highest (docs/ICEBERG_ISSUES.md,
 * C43), so no writer sends an update that does.
 */
final class HighestIds {
  /** The highest schema id; -1 if none. */
  final int schema;
  /** The highest partition spec id; -1 if none. */
  final int spec;

  private HighestIds(int schema, int spec) {
    this.schema = schema;
    this.spec = spec;
  }

  static HighestIds of(Collection<Integer> schemaIds, Collection<Integer> specIds) {
    return new HighestIds(highest(schemaIds), highest(specIds));
  }

  static HighestIds of(TableFields fields) {
    return of(fields.schemasById.keySet(), fields.specsById.keySet());
  }

  static HighestIds of(TableMetadata metadata) {
    return of(metadata.schemasById().keySet(), metadata.specsById().keySet());
  }

  private static int highest(Collection<Integer> ids) {
    int highest = -1;
    for (int id : ids) {
      highest = Math.max(highest, id);
    }
    return highest;
  }

  /**
   * What a table whose highest ids are these loses of them where its head becomes {@code after}'s
   * (a full update): {@code schema N} or {@code spec N}, the highest it had, if {@code after}'s
   * highest is below it; else null. A head with a higher one lacks the old highest legitimately:
   * the builder removes a schema that is no longer the highest.
   */
  String lowered(HighestIds after) {
    if (after.schema < schema) {
      return "schema " + schema;
    }
    if (after.spec < spec) {
      return "spec " + spec;
    }
    return null;
  }

  /**
   * What {@code updates}, applied in their order to a table with schemas {@code schemaIds} and
   * specs {@code specIds}, remove of the table's highest at the point they remove it: {@code schema
   * N} or {@code spec N}; null if they remove neither. A schema or spec the delta adds first is the
   * table's from there on, as the builder applies them (InlineDeltaCodec writes additions before
   * removals).
   */
  static String removed(
      Collection<Integer> schemaIds, Collection<Integer> specIds,
      List<InlineDeltaCodec.DeltaUpdate> updates) {
    TreeSet<Integer> schemas = null;
    TreeSet<Integer> specs = null;
    for (InlineDeltaCodec.DeltaUpdate update : updates) {
      if (update instanceof InlineDeltaCodec.AddSchemaUpdate) {
        schemas = schemas != null ? schemas : new TreeSet<>(schemaIds);
        schemas.add(((InlineDeltaCodec.AddSchemaUpdate) update).schemaId);
      } else if (update instanceof InlineDeltaCodec.RemoveSchemasUpdate) {
        schemas = schemas != null ? schemas : new TreeSet<>(schemaIds);
        List<Integer> removed = ((InlineDeltaCodec.RemoveSchemasUpdate) update).schemaIds;
        if (!schemas.isEmpty() && removed.contains(schemas.last())) {
          return "schema " + schemas.last();
        }
        schemas.removeAll(removed);
      } else if (update instanceof InlineDeltaCodec.AddPartitionSpecUpdate) {
        specs = specs != null ? specs : new TreeSet<>(specIds);
        specs.add(((InlineDeltaCodec.AddPartitionSpecUpdate) update).specId);
      } else if (update instanceof InlineDeltaCodec.RemovePartitionSpecsUpdate) {
        specs = specs != null ? specs : new TreeSet<>(specIds);
        List<Integer> removed = ((InlineDeltaCodec.RemovePartitionSpecsUpdate) update).specIds;
        if (!specs.isEmpty() && removed.contains(specs.last())) {
          return "spec " + specs.last();
        }
        specs.removeAll(removed);
      }
    }
    return null;
  }

  /** Whether {@code updates} remove any schema or partition spec. */
  static boolean removesAny(List<InlineDeltaCodec.DeltaUpdate> updates) {
    for (InlineDeltaCodec.DeltaUpdate update : updates) {
      if (update instanceof InlineDeltaCodec.RemoveSchemasUpdate
          || update instanceof InlineDeltaCodec.RemovePartitionSpecsUpdate) {
        return true;
      }
    }
    return false;
  }
}
