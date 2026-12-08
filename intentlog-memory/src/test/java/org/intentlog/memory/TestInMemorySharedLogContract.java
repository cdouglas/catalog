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
package org.intentlog.memory;

import static org.assertj.core.api.Assertions.assertThat;

import org.intentlog.LogTail;
import org.intentlog.SharedLog;
import org.intentlog.testkit.SharedLogContract;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * The SharedLog contract on the in-memory log, with appends unconditional and conditional; and
 * the size its tails report.
 */
class TestInMemorySharedLogContract {

  @Nested
  class Unconditional extends SharedLogContract {
    @Override
    protected SharedLog newLog() {
      return new InMemorySharedLog("log");
    }

    @Override
    protected boolean refuseNextWrite(Refusal refusal) {
      return notSentNext((InMemorySharedLog) log, refusal);
    }
  }

  @Nested
  class Conditional extends SharedLogContract {
    @Override
    protected SharedLog newLog() {
      return new InMemorySharedLog("log", true);
    }

    @Override
    protected boolean appendsUnconditionally() {
      return false;
    }

    @Override
    protected boolean refuseNextWrite(Refusal refusal) {
      return notSentNext((InMemorySharedLog) log, refusal);
    }
  }

  /**
   * A tail's bytes are those of the checkpoint a read from it starts at and of the records after
   * that checkpoint through it, however many (past the first block of positions it keeps sums for)
   * and wherever the checkpoints are.
   */
  @Test
  void aTailsBytesAreItsCheckpointsAndTheRecordsAfterIt() {
    InMemorySharedLog log = new InMemorySharedLog("log");
    log.putCheckpoint(log.probe(), new byte[7]);
    long records = 0;
    for (int i = 1; i <= 200; i++) {
      log.append(new byte[i], null);
      records += i;
    }
    LogTail before = log.probe();
    assertThat(before.bytes()).isEqualTo(7 + records);
    assertThat(log.read().tail().bytes()).isEqualTo(7 + records);

    log.putCheckpoint(before, new byte[11]);
    log.append(new byte[13], null);
    log.append(new byte[17], null);
    assertThat(log.probe().bytes()).isEqualTo(11 + 13 + 17);
    assertThat(log.read().tail().bytes()).isEqualTo(11 + 13 + 17);
    assertThat(log.readAfter(before).tail().bytes()).isEqualTo(11 + 13 + 17);
  }

  /** The log's next append is not sent; it has no way to be full or refused. */
  private static boolean notSentNext(InMemorySharedLog log, SharedLogContract.Refusal refusal) {
    if (refusal != SharedLogContract.Refusal.NOT_SENT) {
      return false;
    }
    boolean[] once = {true};
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public InMemorySharedLog.WriteFault beforeWrite(
          InMemorySharedLog.Request request, byte[] payload) {
        if (request == InMemorySharedLog.Request.APPEND && once[0]) {
          once[0] = false;
          return InMemorySharedLog.WriteFault.NOT_SENT;
        }
        return InMemorySharedLog.WriteFault.NONE;
      }
    });
    return true;
  }
}
