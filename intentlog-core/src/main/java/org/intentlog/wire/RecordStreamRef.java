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
package org.intentlog.wire;

import java.util.Arrays;

/**
 * The stream a stream log's records are in (log.proto {@code RecordStreamRef}; docs/KAFKA_LOG.md
 * K1, K10): its name in the log's stream store, and the id the store gave it, which a stream
 * deleted and created again under that name does not share.
 */
public record RecordStreamRef(String name, byte[] id) {

  public RecordStreamRef {
    id = id.clone();
  }

  @Override
  public byte[] id() {
    return id.clone();
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof RecordStreamRef r && name.equals(r.name) && Arrays.equals(id, r.id);
  }

  @Override
  public int hashCode() {
    return 31 * name.hashCode() + Arrays.hashCode(id);
  }

  @Override
  public String toString() {
    return name + " (id " + java.util.HexFormat.of().formatHex(id) + ")";
  }
}
