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

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import org.intentlog.StateMachine;
import org.intentlog.kvstore.wire.CasAction;
import org.intentlog.kvstore.wire.DeleteAction;
import org.intentlog.kvstore.wire.KvActionWire;
import org.intentlog.kvstore.wire.KvCheckpoint;
import org.intentlog.kvstore.wire.KvEntry;
import org.intentlog.kvstore.wire.KvIntentionWire;
import org.intentlog.kvstore.wire.PutAction;

/** Serializes KvState and KvIntention to/from protobuf wire bytes. */
public final class KvStateMachine
    implements StateMachine<KvState, KvState.Builder, KvIntention> {

  public static final KvStateMachine INSTANCE = new KvStateMachine();

  private KvStateMachine() {}

  @Override public KvState.Builder empty() { return new KvState.Builder(KvState.empty()); }

  @Override public KvState.Builder decodeCheckpoint(byte[] state) {
    try {
      KvCheckpoint cp = KvCheckpoint.parseFrom(state);
      TreeMap<String, KvState.Entry> m = new TreeMap<>();
      for (KvEntry e : cp.getEntriesList())
        m.put(e.getKey(), new KvState.Entry(e.getValue().toByteArray(), e.getVersion()));
      return new KvState.Builder(new KvState(m));
    } catch (InvalidProtocolBufferException ex) {
      throw new IllegalArgumentException("bad checkpoint", ex);
    }
  }

  @Override public byte[] encodeCheckpoint(KvState state) {
    KvCheckpoint.Builder b = KvCheckpoint.newBuilder();
    for (var e : state.entries().entrySet())
      b.addEntries(KvEntry.newBuilder()
          .setKey(e.getKey())
          .setValue(ByteString.copyFrom(e.getValue().value()))
          .setVersion(e.getValue().version));
    return b.build().toByteArray();
  }

  @Override public KvIntention decodeIntention(byte[] intention) {
    try {
      KvIntentionWire w = KvIntentionWire.parseFrom(intention);
      List<KvIntention.Action> acts = new ArrayList<>();
      for (KvActionWire a : w.getActionsList()) {
        if (a.hasPut()) acts.add(new KvIntention.Put(a.getPut().getKey(),
            a.getPut().getValue().toByteArray()));
        else if (a.hasDel()) acts.add(new KvIntention.Delete(a.getDel().getKey()));
        else if (a.hasCas()) acts.add(new KvIntention.Cas(a.getCas().getKey(),
            a.getCas().getExpectedVersion(), a.getCas().getNewValue().toByteArray()));
      }
      return new KvIntention(acts);
    } catch (InvalidProtocolBufferException ex) {
      throw new IllegalArgumentException("bad intention", ex);
    }
  }

  @Override public byte[] encodeIntention(KvIntention intention) {
    KvIntentionWire.Builder w = KvIntentionWire.newBuilder();
    for (KvIntention.Action a : intention.actions()) {
      KvActionWire.Builder aw = KvActionWire.newBuilder();
      if (a instanceof KvIntention.Put p)
        aw.setPut(PutAction.newBuilder().setKey(p.key())
            .setValue(ByteString.copyFrom(p.value())));
      else if (a instanceof KvIntention.Delete d)
        aw.setDel(DeleteAction.newBuilder().setKey(d.key()));
      else if (a instanceof KvIntention.Cas c)
        aw.setCas(CasAction.newBuilder().setKey(c.key())
            .setExpectedVersion(c.expectedVersion())
            .setNewValue(ByteString.copyFrom(c.newValue())));
      w.addActions(aw);
    }
    return w.build().toByteArray();
  }
}
