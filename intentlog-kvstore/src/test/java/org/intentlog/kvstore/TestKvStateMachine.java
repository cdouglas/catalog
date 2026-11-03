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

import java.util.List;
import org.junit.jupiter.api.Test;

class TestKvStateMachine {

  private static KvState apply(KvState s, KvIntention i) {
    KvState.Builder b = new KvState.Builder(s);
    if (!i.verify(b)) throw new IllegalStateException("verify false");
    i.apply(b);
    return b.build();
  }

  @Test void s1_deterministic_verify_and_apply() {
    KvIntention put = new KvIntention(List.of(new KvIntention.Put("k", "v".getBytes())));
    KvState a = apply(KvState.empty(), put);
    KvState b = apply(KvState.empty(), put);
    assertThat(a).isEqualTo(b);
  }

  @Test void s2_verify_stable_after_apply() {
    KvIntention put = new KvIntention(List.of(new KvIntention.Put("k", "v".getBytes())));
    KvIntention cas = new KvIntention(
        List.of(new KvIntention.Cas("k", 0L, "w".getBytes())));
    KvState s0 = apply(KvState.empty(), put);
    assertThat(cas.verify(new KvState.Builder(s0))).isFalse();
    KvState s1 = apply(s0, new KvIntention(List.of(new KvIntention.Put("k", "x".getBytes()))));
    assertThat(cas.verify(new KvState.Builder(s1))).isFalse();
  }

  @Test void s3_apply_bumps_version() {
    KvState s0 = apply(KvState.empty(),
        new KvIntention(List.of(new KvIntention.Put("k", "a".getBytes()))));
    KvState s1 = apply(s0,
        new KvIntention(List.of(new KvIntention.Put("k", "b".getBytes()))));
    assertThat(s0.get("k").version).isEqualTo(1L);
    assertThat(s1.get("k").version).isEqualTo(2L);
  }

  @Test void s4_checkpoint_round_trip() {
    KvState s0 = apply(KvState.empty(),
        new KvIntention(List.of(new KvIntention.Put("a", "1".getBytes()),
            new KvIntention.Put("b", "2".getBytes()))));
    byte[] ck = KvStateMachine.INSTANCE.encodeCheckpoint(s0);
    KvState s1 = KvStateMachine.INSTANCE.decodeCheckpoint(ck).build();
    assertThat(s1).isEqualTo(s0);
  }

  @Test void intention_round_trip() {
    KvIntention i0 = new KvIntention(List.of(
        new KvIntention.Put("k", "v".getBytes()),
        new KvIntention.Cas("k", 1L, "w".getBytes()),
        new KvIntention.Delete("gone")));
    byte[] bytes = KvStateMachine.INSTANCE.encodeIntention(i0);
    KvIntention i1 = KvStateMachine.INSTANCE.decodeIntention(bytes);
    assertThat(i1).isEqualTo(i0);
  }

  @Test void s5_empty_state_checkpoint_round_trip() {
    assertThat(KvStateMachine.INSTANCE.decodeCheckpoint(
        KvStateMachine.INSTANCE.encodeCheckpoint(KvState.empty())).build())
        .isEqualTo(KvState.empty());
  }
}

