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

import java.util.List;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * On a cluster of processes, fails a test class whose jobs left an {@code S3FileIO} open that
 * nothing holds (docs/ICEBERG_ISSUES.md C38 and C39): once the class has run, the test JVM and
 * each of the cluster's processes collect their garbage and run their finalizers, and an {@code
 * S3FileIO} reached so warns with the stack that made it. The dynamic sink's serializer cache keeps
 * a catalog for as long as its serializer lives, upstream's choice (apache/iceberg #17437), which
 * C39 accepts. The MiniCluster's stores are in memory, where {@link CountedAtomicFileIO} counts
 * the catalogs a job leaves open instead.
 */
final class UnclosedFileIOs implements BeforeAllCallback, AfterAllCallback {

  private static final ExtensionContext.Namespace NAMESPACE =
      ExtensionContext.Namespace.create(UnclosedFileIOs.class);
  private static final String UNCLOSED = "WARN Unclosed S3FileIO instance";
  private static final String SERIALIZER_CACHE =
      "org.apache.iceberg.flink.sink.dynamic.TableSerializerCache";

  @Override
  public void beforeAll(ExtensionContext context) {
    if (Flinks.PROCESSES) {
      context.getStore(NAMESPACE).put(Warnings.class, Warnings.of(S3FileIO.class));
    }
  }

  @Override
  public void afterAll(ExtensionContext context) {
    Warnings warnings = context.getStore(NAMESPACE).remove(Warnings.class, Warnings.class);
    if (warnings == null) {
      return;
    }
    try {
      Flinks.collectGarbage();
      List<String> unclosed =
          warnings.events().stream()
              .filter(event -> event.startsWith(UNCLOSED))
              .filter(event -> !event.contains(SERIALIZER_CACHE))
              .toList();
      assertThat(unclosed)
          .as(
              "Iceberg issue C38 or C39 is back: see docs/ICEBERG_ISSUES.md (%s)",
              context.getDisplayName())
          .isEmpty();
    } finally {
      warnings.close();
    }
  }
}
