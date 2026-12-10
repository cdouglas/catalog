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

import java.util.EnumSet;

/**
 * The smallest separation of a table's concerns: its properties, and everything else. A record
 * that does not touch properties, or touches nothing else by key (a change of properties alone
 * whose keys apply where it lands: docs/SPEC.md "Property Changes"), applies on a table whose
 * properties alone changed since its writer read it; any other change is a conflict, as under the
 * Lamport clock.
 *
 * <p>The state is one stamp: the version at which anything other than properties last changed,
 * which every change but one of properties alone moves. A record that touches properties
 * otherwise (versioned, or with more) has the Lamport witness, so no witness reads when properties
 * changed, and the state does not keep it.
 */
final class LamportMinusPropertiesEncoding extends ConcernEncoding {

  static final String NAME = "lamport-minus-properties";

  static final LamportMinusPropertiesEncoding INSTANCE = new LamportMinusPropertiesEncoding();

  /** Its one concern: anything other than properties. */
  private static final int REST = 0;

  private LamportMinusPropertiesEncoding() {
    // no ref or partition stamps: no witness of its reads one
    super(new ConcernStamps.Layout(new int[] {REST}, EnumSet.noneOf(ConcernStamps.Ref.class), 0,
        EnumSet.noneOf(ConcernStamps.Partition.class), 0, BucketHash.NONE));
  }

  @Override
  public String name() {
    return NAME;
  }

  /**
   * A change of properties alone by key reads its one stamp, every change but of properties: its
   * keys apply where it lands, after property changes since, in log order (docs/SPEC.md "Property
   * Changes"). Another record that touches properties (versioned, or with more) conflicts with any
   * change; one that does not reads the stamp too.
   */
  @Override
  Witness reads(int base, TableChange change, ReplayView landing) {
    if (change.concerns.contains(TableChange.Concern.PROPERTIES) && !change.byKey()) {
      return null; // a versioned property change, or one with more, conflicts with any change
    }
    return Witness.of(base).concern(REST);
  }

  /** A read witness reads every change but a property change: it stamps no refs. */
  @Override
  Witness readWitness(int base, java.util.List<String> refs) {
    return Witness.of(base).concern(REST);
  }

  @Override
  String unseparated(TableChange change) {
    return "touches properties";
  }

  @Override
  String concernName(int concern) {
    return "other than properties";
  }

  @Override
  void stamp(TableChange change, int version, ConcernStamps stamps) {
    if (!change.onlyProperties()) {
      stamps.stampConcern(REST, version);
    }
  }
}
