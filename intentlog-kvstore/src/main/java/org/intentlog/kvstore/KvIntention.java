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

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.intentlog.Intention;

/** A batch of KV operations (put, delete, CAS) that applies as a unit. */
public final class KvIntention implements Intention<KvState.Builder> {

  public sealed interface Action permits Put, Delete, Cas {}

  public record Put(String key, byte[] value) implements Action {
    @Override public boolean equals(Object o) {
      return o instanceof Put p && key.equals(p.key) && Arrays.equals(value, p.value);
    }
    @Override public int hashCode() { return Objects.hash(key, Arrays.hashCode(value)); }
  }

  public record Delete(String key) implements Action {}

  public record Cas(String key, long expectedVersion, byte[] newValue) implements Action {
    @Override public boolean equals(Object o) {
      return o instanceof Cas c && key.equals(c.key) && expectedVersion == c.expectedVersion
          && Arrays.equals(newValue, c.newValue);
    }
    @Override public int hashCode() {
      return Objects.hash(key, Long.hashCode(expectedVersion), Arrays.hashCode(newValue));
    }
  }

  private final List<Action> actions;

  public KvIntention(List<Action> actions) { this.actions = List.copyOf(actions); }

  public List<Action> actions() { return actions; }

  @Override public boolean verify(KvState.Builder state) {
    for (Action a : actions) {
      if (a instanceof Cas c) {
        KvState.Entry e = state.get(c.key());
        long have = e == null ? 0L : e.version;
        if (have != c.expectedVersion()) return false;
      }
    }
    return true;
  }

  @Override public void apply(KvState.Builder state) {
    for (Action a : actions) {
      if (a instanceof Put p) state.put(p.key(), p.value());
      else if (a instanceof Delete d) state.delete(d.key());
      else if (a instanceof Cas c) state.put(c.key(), c.newValue());
    }
  }

  @Override public String explain(KvState.Builder state) {
    for (Action a : actions) {
      if (a instanceof Cas c) {
        KvState.Entry e = state.get(c.key());
        long have = e == null ? 0L : e.version;
        if (have != c.expectedVersion()) return "cas:" + c.key();
      }
    }
    return null;
  }

  @Override public boolean equals(Object o) {
    if (!(o instanceof KvIntention i)) return false;
    if (i.actions.size() != actions.size()) return false;
    for (int k = 0; k < actions.size(); k++) {
      if (!actionsEqual(actions.get(k), i.actions.get(k))) return false;
    }
    return true;
  }

  private static boolean actionsEqual(Action a, Action b) {
    if (a instanceof Put x && b instanceof Put y)
      return x.key().equals(y.key()) && Arrays.equals(x.value(), y.value());
    if (a instanceof Delete x && b instanceof Delete y) return x.key().equals(y.key());
    if (a instanceof Cas x && b instanceof Cas y)
      return x.key().equals(y.key()) && x.expectedVersion() == y.expectedVersion()
          && Arrays.equals(x.newValue(), y.newValue());
    return false;
  }

  @Override public int hashCode() {
    int h = 1;
    for (Action a : actions) {
      int ah;
      if (a instanceof Put p) ah = Objects.hash(p.key(), Arrays.hashCode(p.value()));
      else if (a instanceof Delete d) ah = d.key().hashCode();
      else { Cas c = (Cas) a;
        ah = Objects.hash(c.key(), Long.hashCode(c.expectedVersion()), Arrays.hashCode(c.newValue())); }
      h = 31 * h + ah;
    }
    return h;
  }
}
