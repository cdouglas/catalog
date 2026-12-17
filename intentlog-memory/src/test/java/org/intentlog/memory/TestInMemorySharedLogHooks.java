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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.intentlog.LogTail;
import org.intentlog.Receipt;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The in-memory log's hooks run outside its lock: a hook may wait on requests other threads make
 * of the log, as a hook that runs another writer's commit waits on the threads its Iceberg
 * operation reads manifests with (a page get each: round main12-s-1's faultA2.3 hung on one).
 */
class TestInMemorySharedLogHooks {

  private static final byte[] PAGE = bytes("page");

  @ParameterizedTest
  @EnumSource(InMemorySharedLog.Request.class)
  void aHookMayWaitOnAnotherThreadsRequests(InMemorySharedLog.Request hooked) throws Exception {
    InMemorySharedLog log = new InMemorySharedLog("log");
    log.putCheckpoint(log.probe(), bytes("root"));
    LogTail root = log.probe();
    Receipt first = log.append(bytes("r1"), null);
    LogTail tail = log.probe();
    log.putCheckpoint(tail, bytes("checkpoint"));
    log.pages().put("p", PAGE);

    AtomicBoolean armed = new AtomicBoolean(true);
    AtomicReference<String> waited = new AtomicReference<>();
    log.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public InMemorySharedLog.WriteFault beforeWrite(
          InMemorySharedLog.Request request, byte[] payload) {
        hook(request);
        return InMemorySharedLog.WriteFault.NONE;
      }

      @Override
      public InMemorySharedLog.ReadShape beforeRead(InMemorySharedLog.Request request) {
        hook(request);
        return InMemorySharedLog.ReadShape.NORMAL;
      }

      @Override
      public InMemorySharedLog.PageFault beforePage(
          InMemorySharedLog.Request request, String name) {
        hook(request);
        return InMemorySharedLog.PageFault.NONE;
      }

      // Another thread reads the log and gets a page, and the hook waits for it
      private void hook(InMemorySharedLog.Request request) {
        if (request != hooked || !armed.compareAndSet(true, false)) {
          return;
        }
        CompletableFuture<String> other = CompletableFuture.supplyAsync(() ->
            log.readAfter(root).records().size() + " records, page "
                + new String(log.pages().get("p").orElseThrow(), StandardCharsets.UTF_8));
        try {
          waited.set(other.get(5, TimeUnit.SECONDS));
        } catch (TimeoutException e) {
          waited.set("timed out");
        } catch (Exception e) {
          waited.set(e.toString());
        }
      }
    });

    switch (hooked) {
      case APPEND -> log.append(bytes("r2"), null);
      case PUT_CHECKPOINT -> log.putCheckpoint(log.probe(), bytes("checkpoint"));
      case TRIM -> log.trim(tail);
      case READ -> log.read();
      case READ_THROUGH -> log.readThrough(first, Duration.ZERO);
      case READ_AFTER -> log.readAfter(tail);
      case PROBE -> log.probe();
      case PUT_PAGE -> log.pages().put("q", PAGE);
      case GET_PAGE -> log.pages().get("p");
      case DELETE_PAGE -> log.pages().delete("p");
      case LIST_PAGES -> log.pages().list();
    }

    assertThat(armed).as("the hook ran").isFalse();
    assertThat(waited.get()).as("what the other thread read while the hook waited")
        .isEqualTo("1 records, page page");
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }
}
