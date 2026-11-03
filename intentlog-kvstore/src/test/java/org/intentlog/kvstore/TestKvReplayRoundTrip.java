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
package org.intentlog.kvstore;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class TestKvReplayRoundTrip {

  @Test void replay_from_checkpoint_matches_direct_apply() {
    List<KvIntention> seq = List.of(
        new KvIntention(List.of(new KvIntention.Put("a", "1".getBytes()))),
        new KvIntention(List.of(new KvIntention.Put("b", "2".getBytes()))),
        new KvIntention(List.of(new KvIntention.Cas("a", 1L, "3".getBytes()))),
        new KvIntention(List.of(new KvIntention.Delete("b"))));

    KvState direct = foldOntoEmpty(seq);

    byte[] ck = KvStateMachine.INSTANCE.encodeCheckpoint(direct);
    List<byte[]> wire = new ArrayList<>();
    for (KvIntention i : seq) wire.add(KvStateMachine.INSTANCE.encodeIntention(i));

    KvState.Builder b = KvStateMachine.INSTANCE.decodeCheckpoint(ck);
    KvState replayed = b.build();
    assertThat(replayed).isEqualTo(direct);

    KvState.Builder fromEmpty = KvStateMachine.INSTANCE.empty();
    for (byte[] bytes : wire) {
      KvIntention i = KvStateMachine.INSTANCE.decodeIntention(bytes);
      if (i.verify(fromEmpty)) i.apply(fromEmpty);
    }
    assertThat(fromEmpty.build()).isEqualTo(direct);
  }

  private static KvState foldOntoEmpty(List<KvIntention> seq) {
    KvState.Builder b = KvStateMachine.INSTANCE.empty();
    for (KvIntention i : seq) {
      if (i.verify(b)) i.apply(b);
    }
    return b.build();
  }
}
