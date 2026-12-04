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
package org.intentlog.azure;

import com.azure.core.credential.AzureSasCredential;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An experiment on a real account, not a test: whole reads of one Append Blob while writers append
 * to it, against the same reads of it once the appends stop (AZURE_LOG.md "Failures": Azure resets
 * long reads of a blob under heavy appends). Each phase reads the blob from offset 0 in a loop and
 * tallies outcomes by exception class and message. Arguments: writers, seconds per phase, block
 * bytes; keep writers x seconds x the account's append rate under 50,000 blocks. Environment, as
 * {@link AzureAppendBlobStoreIT}'s: AZURE_LOG_IT_CONTAINER_URL and AZURE_STORAGE_SAS.
 */
public final class AppendBlobReadsUnderAppends {
  private AppendBlobReadsUnderAppends() {}

  public static void main(String[] args) throws Exception {
    int writers = Integer.parseInt(args[0]);
    int seconds = Integer.parseInt(args[1]);
    int blockBytes = Integer.parseInt(args[2]);
    String url = System.getenv("AZURE_LOG_IT_CONTAINER_URL");
    String sas = System.getenv("AZURE_STORAGE_SAS");
    AzureAppendBlobStore store = AzureAppendBlobStore.create(url,
        new AzureSasCredential(sas.startsWith("?") ? sas.substring(1) : sas));
    String name = "reads-under-appends/" + UUID.randomUUID() + "/seg";
    store.createAppendBlob(name, Map.of());
    byte[] block = new byte[blockBytes];
    AtomicBoolean appending = new AtomicBoolean(true);
    AtomicLong appended = new AtomicLong();
    AtomicLong appendErrors = new AtomicLong();
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    for (int w = 0; w < writers; w++) {
      pool.submit(() -> {
        while (appending.get()) {
          try {
            store.appendBlockCounted(name, block);
            appended.incrementAndGet();
          } catch (RuntimeException e) {
            appendErrors.incrementAndGet();
          }
        }
      });
    }
    try {
      Thread.sleep(2000); // the blob grows a little first
      phase("appending", store, name, seconds, appended);
      appending.set(false);
      pool.shutdown();
      pool.awaitTermination(60, TimeUnit.SECONDS);
      System.out.printf(
          "appended %d blocks, %d append errors%n", appended.get(), appendErrors.get());
      phase("static", store, name, seconds, appended);
    } finally {
      appending.set(false);
      pool.shutdownNow();
      store.delete(name);
    }
  }

  private static void phase(String label, AppendBlobStore store, String name, int seconds,
      AtomicLong appended) {
    Map<String, Integer> outcomes = new ConcurrentHashMap<>();
    long end = System.nanoTime() + seconds * 1_000_000_000L;
    long reads = 0;
    long bytes = 0;
    long ms = 0;
    long before = appended.get();
    while (System.nanoTime() < end) {
      long t = System.nanoTime();
      String outcome;
      try {
        AppendBlobStore.Blob b = store.read(name, 0);
        bytes += b.bytes().length;
        outcome = "ok";
      } catch (RuntimeException e) {
        Throwable c = e;
        while (c.getCause() != null && c.getCause() != c) {
          c = c.getCause();
        }
        String msg = String.valueOf(c.getMessage());
        outcome = c.getClass().getSimpleName() + ": "
            + msg.substring(0, Math.min(80, msg.length())).replaceAll("sig=[^& ]*", "sig=R");
      }
      ms += (System.nanoTime() - t) / 1_000_000;
      reads++;
      outcomes.merge(outcome, 1, Integer::sum);
    }
    System.out.printf("%s: %d reads, %.0f ms each, %.0f KB each, appends/s %.0f, outcomes %s%n",
        label, reads, (double) ms / reads,
        bytes / 1024.0 / Math.max(1, outcomes.getOrDefault("ok", 1)),
        (appended.get() - before) / (double) seconds, outcomes);
  }
}
