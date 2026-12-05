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
package org.intentlog.fileio;

import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.intentlog.SharedLog;
import org.intentlog.memory.InMemoryRecordStreams;
import org.intentlog.testkit.SharedLogContract;
import org.junit.jupiter.api.Nested;

class TestStreamLogContract {

  static final String LOCATION = "mem:///warehouse/catalog";

  static StreamLog log(InMemoryRecordStreams streams, long trimLagMs) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    AtomicFileLog catalog = AtomicFileLog.streamed(io, LOCATION, () -> 42L, false);
    return new StreamLog(catalog, streams, StreamLog.Options.defaults().withTrimLagMs(trimLagMs));
  }

  /** The contract, with the store's next append refused on request (P6). */
  abstract static class OnStreams extends SharedLogContract {
    final InMemoryRecordStreams streams = new InMemoryRecordStreams(1L << 20, 3L);
    private boolean refuse = false;

    OnStreams() {
      streams.intercept((op, name) -> {
        if (refuse && op == InMemoryRecordStreams.Op.APPEND) {
          refuse = false;
          return InMemoryRecordStreams.Fault.REFUSED;
        }
        return InMemoryRecordStreams.Fault.NONE;
      });
    }

    @Override
    protected boolean refuseNextWrite(Refusal refusal) {
      if (refusal != Refusal.REFUSED) {
        return false;
      }
      refuse = true;
      return true;
    }
  }

  /** The default: a trim deletes no record. */
  @Nested
  class TrimNever extends OnStreams {
    @Override
    protected SharedLog newLog() {
      return log(streams, StreamLog.NEVER);
    }
  }

  /** A trim that lags by 5 minutes: no record is deleted in a case. */
  @Nested
  class TrimLags extends OnStreams {
    @Override
    protected SharedLog newLog() {
      return log(streams, 300_000L);
    }
  }

  /** A trim that does not lag: every record a checkpoint covers is deleted. */
  @Nested
  class TrimAtOnce extends OnStreams {
    @Override
    protected SharedLog newLog() {
      return log(streams, -1L);
    }
  }
}
