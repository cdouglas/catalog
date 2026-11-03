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
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.intentlog.StateMachine;

/** Immutable snapshot of a key-value store: string keys, byte-array values, per-key versions. */
public final class KvState {
  private final Map<String, Entry> entries;

  public static final class Entry {
    private final byte[] value;
    public final long version;

    public Entry(byte[] value, long version) {
      this.value = value;
      this.version = version;
    }

    public byte[] value() { return value.clone(); }

    @Override public boolean equals(Object o) {
      return o instanceof Entry e && version == e.version && Arrays.equals(value, e.value);
    }

    @Override public int hashCode() {
      return Objects.hash(version, Arrays.hashCode(value));
    }
  }

  KvState(Map<String, Entry> entries) {
    this.entries = Collections.unmodifiableMap(new TreeMap<>(entries));
  }

  public static KvState empty() { return new KvState(Map.of()); }

  public Map<String, Entry> entries() { return entries; }

  public Entry get(String key) { return entries.get(key); }

  @Override public boolean equals(Object o) {
    return o instanceof KvState s && entries.equals(s.entries);
  }

  @Override public int hashCode() { return entries.hashCode(); }

  public static final class Builder implements StateMachine.Builder<KvState> {
    private final TreeMap<String, Entry> entries;

    Builder(KvState state) { this.entries = new TreeMap<>(state.entries); }

    public Entry get(String key) { return entries.get(key); }

    public void put(String key, byte[] value) {
      Entry prev = entries.get(key);
      long v = prev == null ? 1L : prev.version + 1L;
      entries.put(key, new Entry(value.clone(), v));
    }

    public void delete(String key) { entries.remove(key); }

    @Override public KvState build() { return new KvState(entries); }
  }
}
