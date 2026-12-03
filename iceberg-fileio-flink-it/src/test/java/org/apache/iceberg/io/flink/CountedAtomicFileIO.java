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
package org.apache.iceberg.io.flink;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.iceberg.io.NamedInMemoryAtomicFileIO;
import org.apache.iceberg.io.flink.Flinks.Kind;

/**
 * The store of a job's FileIOCatalogs, which records each instance a catalog of the job loaded and
 * has not closed since, with the stack that loaded it, so that a test can check that a Flink job
 * closes every catalog it loads (docs/ICEBERG_ISSUES.md C39): a FileIOCatalog loads the FileIO its
 * {@code io-impl} names when it opens, with its own properties, and closes it when it closes. The
 * test sees only a job on the MiniCluster, in its own JVM: a cluster of processes loads its
 * catalogs in theirs.
 */
public class CountedAtomicFileIO extends NamedInMemoryAtomicFileIO {

  /** The job whose catalogs the instance counts in, a property of the job's catalogs. */
  static final String JOB = "flink-it.job";

  /** The catalog's own load of its store, which its close closes. */
  private static final String CATALOG = "org.apache.iceberg.io.FileIOCatalog";

  /**
   * The dynamic sink's serializer cache keeps a catalog for as long as its serializer lives, which
   * has no lifecycle to close it in: upstream's choice (apache/iceberg #17437), which C39 accepts.
   */
  private static final String SERIALIZER_CACHE =
      "org.apache.iceberg.flink.sink.dynamic.TableSerializerCache";

  /**
   * A metadata-table split rebuilds its table's FileIO by name, which reads the manifests whose
   * content the catalog holds through the catalog: each JVM opens it once and keeps it
   * (docs/INLINE_MANIFESTS.md MD1), so no task's close closes it.
   */
  private static final String CATALOG_REACH = "org.apache.iceberg.io.CatalogReach";

  private static final Map<CountedAtomicFileIO, Throwable> OPEN =
      Collections.synchronizedMap(new IdentityHashMap<>());
  private static final Map<String, AtomicInteger> LOADED = new ConcurrentHashMap<>();

  private String job = null;

  public CountedAtomicFileIO() {}

  @Override
  public void initialize(Map<String, String> properties) {
    super.initialize(properties);
    Throwable stack = new Throwable("loaded");
    if (properties.get(JOB) != null && loadedBy(stack, CATALOG)) {
      this.job = properties.get(JOB);
      LOADED.computeIfAbsent(job, j -> new AtomicInteger()).incrementAndGet();
      OPEN.put(this, stack);
    }
  }

  @Override
  public void close() {
    try {
      super.close();
    } finally {
      OPEN.remove(this);
    }
  }

  /**
   * Fails unless every catalog the job loaded is closed, but the dynamic sink's serializer cache's
   * and those a JVM keeps to read held manifests through, once the job has ended; a job is over
   * before its tasks are gone, so it waits up to ten seconds. Checks nothing of the reference's
   * job, nor on a cluster of processes, whose catalogs {@link Kind#jobLoader} doesn't count.
   */
  static void assertJobClosedItsCatalogs(Kind kind, String job) throws InterruptedException {
    if (!kind.isFileIOCatalog() || Flinks.PROCESSES) {
      return;
    }
    assertThat(LOADED.getOrDefault(job, new AtomicInteger()).get())
        .as("%s: the job's catalogs loaded their stores through %s", job, CATALOG)
        .isPositive();
    long deadline = System.currentTimeMillis() + 10_000;
    List<String> open = open(job);
    while (!open.isEmpty() && System.currentTimeMillis() < deadline) {
      Thread.sleep(100);
      open = open(job);
    }
    assertThat(open)
        .as("Iceberg issue C39 is back: see docs/ICEBERG_ISSUES.md (%s)", job)
        .isEmpty();
  }

  private static boolean loadedBy(Throwable stack, String className) {
    return Arrays.stream(stack.getStackTrace())
        .anyMatch(frame -> frame.getClassName().equals(className));
  }

  /** Where each of the job's open catalogs was loaded: its frames in Iceberg's Flink module. */
  private static List<String> open(String job) {
    List<Throwable> stacks;
    synchronized (OPEN) {
      stacks =
          OPEN.entrySet().stream()
              .filter(entry -> job.equals(entry.getKey().job))
              .map(Map.Entry::getValue)
              .collect(Collectors.toList());
    }
    return stacks.stream()
        .filter(stack -> !loadedBy(stack, SERIALIZER_CACHE) && !loadedBy(stack, CATALOG_REACH))
        .map(
            stack ->
                Arrays.stream(stack.getStackTrace())
                    .filter(frame -> frame.getClassName().startsWith("org.apache.iceberg.flink."))
                    .map(StackTraceElement::toString)
                    .collect(Collectors.joining(" < ")))
        .collect(Collectors.toList());
  }
}
