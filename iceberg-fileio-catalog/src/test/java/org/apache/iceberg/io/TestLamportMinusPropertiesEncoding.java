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

import org.junit.jupiter.api.Test;

/** {@code LamportMinusPropertiesEncoding} meets the conflict-encoding contract. */
class TestLamportMinusPropertiesEncoding extends ConflictEncodingContract {
  @Override
  String encoding() {
    return LamportMinusPropertiesEncoding.NAME;
  }

  /** Its state is its two concerns' stamps: no witness of its reads a ref, so it keeps none. */
  @Test
  void itsStateIsTwoStamps() {
    EncodingState.Codec codec = LamportMinusPropertiesEncoding.INSTANCE.stateCodec();
    ConcernStamps stamps = (ConcernStamps) codec.empty();
    stamps.stampAll(1);
    assertThat(stamps.refBuckets()).isZero();
    assertThat(codec.encode(stamps)).hasSize(4); // two field-1 varints of 1
    assertThat(codec.decode(codec.encode(stamps))).isEqualTo(stamps);
  }
}
