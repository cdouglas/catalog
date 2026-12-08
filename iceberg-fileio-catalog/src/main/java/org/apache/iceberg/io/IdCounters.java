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

import java.util.List;
import java.util.Set;
import org.apache.iceberg.TableMetadata;

/**
 * An inline table's last assigned schema and spec ids, with the ids it has (SPEC_TM.md, "Schema
 * and spec id counters"). The fork's TableMetadata keeps both counters, at or above the highest id
 * the table has, and its builder numbers a new schema or spec past them, so a removed schema's or
 * spec's id never names another. A record that numbers a new one at or below its table's counter,
 * or lowers a counter, is one no writer sends.
 */
final class IdCounters {
  final int lastSchemaId;
  final int lastSpecId;
  final Set<Integer> schemaIds;
  final Set<Integer> specIds;

  private IdCounters(int lastSchemaId, int lastSpecId, Set<Integer> schemaIds, Set<Integer> specIds) {
    this.lastSchemaId = lastSchemaId;
    this.lastSpecId = lastSpecId;
    this.schemaIds = schemaIds;
    this.specIds = specIds;
  }

  static IdCounters of(TableFields fields) {
    return new IdCounters(fields.lastSchemaId, fields.lastSpecId,
        Set.copyOf(fields.schemasById.keySet()), Set.copyOf(fields.specsById.keySet()));
  }

  static IdCounters of(TableMetadata metadata) {
    return new IdCounters(metadata.lastSchemaId(), metadata.lastSpecId(),
        Set.copyOf(metadata.schemasById().keySet()), Set.copyOf(metadata.specsById().keySet()));
  }

  /** Whether {@code updates} add a schema or a partition spec. */
  static boolean addsAny(List<InlineDeltaCodec.DeltaUpdate> updates) {
    for (InlineDeltaCodec.DeltaUpdate update : updates) {
      if (update instanceof InlineDeltaCodec.AddSchemaUpdate
          || update instanceof InlineDeltaCodec.AddPartitionSpecUpdate) {
        return true;
      }
    }
    return false;
  }

  /**
   * What of {@code updates}, a delta on a table with these counters, numbers a new schema or spec
   * at or below the counter it applies on (each addition raising it, as the builder does); null if
   * nothing does. A delta adds only schemas and specs its base lacks (InlineDeltaCodec diffs their
   * ids), and its writer's builder numbered each past the counters.
   */
  String renumbered(List<InlineDeltaCodec.DeltaUpdate> updates) {
    int schema = lastSchemaId;
    int spec = lastSpecId;
    for (InlineDeltaCodec.DeltaUpdate update : updates) {
      if (update instanceof InlineDeltaCodec.AddSchemaUpdate) {
        int id = ((InlineDeltaCodec.AddSchemaUpdate) update).schemaId;
        if (id <= schema) {
          return "numbers a new schema " + id + ", at or below the table's last schema id " + schema;
        }
        schema = id;
      } else if (update instanceof InlineDeltaCodec.AddPartitionSpecUpdate) {
        int id = ((InlineDeltaCodec.AddPartitionSpecUpdate) update).specId;
        if (id <= spec) {
          return "numbers a new spec " + id + ", at or below the table's last spec id " + spec;
        }
        spec = id;
      }
    }
    return null;
  }

  /**
   * What a full update whose head has {@code head}'s counters and ids does wrong on a table with
   * these: lowers a counter, or numbers a schema or spec the table lacks at or below its counter;
   * null if neither.
   */
  String renumbered(IdCounters head) {
    if (head.lastSchemaId < lastSchemaId) {
      return "lowers the table's last schema id " + lastSchemaId + " to " + head.lastSchemaId;
    }
    for (int id : head.schemaIds) {
      if (!schemaIds.contains(id) && id <= lastSchemaId) {
        return "numbers a new schema " + id + ", at or below the table's last schema id "
            + lastSchemaId;
      }
    }
    if (head.lastSpecId < lastSpecId) {
      return "lowers the table's last spec id " + lastSpecId + " to " + head.lastSpecId;
    }
    for (int id : head.specIds) {
      if (!specIds.contains(id) && id <= lastSpecId) {
        return "numbers a new spec " + id + ", at or below the table's last spec id " + lastSpecId;
      }
    }
    return null;
  }
}
