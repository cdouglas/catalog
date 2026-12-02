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
package org.apache.iceberg.io.contention;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * The contention driver's captured log ({@code capture_log}) holds every record the catalog
 * object's writes landed once, in the order they landed, whatever a replace rewrites of the log.
 */
class TestContentionCapture {

  private static byte[] record(String name) {
    return name.getBytes(StandardCharsets.UTF_8);
  }

  private static List<byte[]> records(String... names) {
    return java.util.Arrays.stream(names).map(TestContentionCapture::record)
        .collect(Collectors.toList());
  }

  private static List<String> names(ContentionRun.Capture capture) {
    return capture.records().stream().map(r -> new String(r, StandardCharsets.UTF_8))
        .collect(Collectors.toList());
  }

  @Test
  void aCompactionSentAgainKeepsOnlyItsOwnRecords() {
    ContentionRun.Capture capture = new ContentionRun.Capture();
    capture.landed(true, List.of()); // the catalog's creation
    capture.landed(false, records("a1"));
    capture.landed(false, records("a2"));
    // A compaction of the version a2 made loses to a3 and a4, and is sent again with them copied
    // in front of its GC record and PageOut
    capture.landed(false, records("a3"));
    capture.landed(false, records("a4"));
    capture.landed(true, records("a3", "a4", "gc1", "page1"));

    assertThat(names(capture)).containsExactly("a1", "a2", "a3", "a4", "gc1", "page1");
    assertThat(capture.copies()).isEqualTo(2);
    assertThat(capture.bytes()).isEqualTo(4 * 2 + 3 + 5);
  }

  @Test
  void aReplaceThatCopiesNothingKeepsItsRecords() {
    ContentionRun.Capture capture = new ContentionRun.Capture();
    capture.landed(true, List.of());
    capture.landed(false, records("a1"));
    capture.landed(true, records("gc1")); // a compaction that landed when first sent
    capture.landed(true, records("c1")); // a commit's replace with its record (fused)

    assertThat(names(capture)).containsExactly("a1", "gc1", "c1");
    assertThat(capture.copies()).isZero();
  }

  @Test
  void anAppendIsKeptWhateverItHolds() {
    ContentionRun.Capture capture = new ContentionRun.Capture();
    capture.landed(true, List.of());
    capture.landed(false, records("a1"));
    // A resend of a write whose outcome was unknown lands a copy, which the log holds twice
    capture.landed(false, records("a1"));

    assertThat(names(capture)).containsExactly("a1", "a1");
    assertThat(capture.copies()).isZero();
  }

  @Test
  void aReplaceRewritingTheLogsTailKeepsWhatFollowsIt() {
    ContentionRun.Capture capture = new ContentionRun.Capture();
    capture.landed(true, List.of());
    capture.landed(false, records("a1"));
    capture.landed(true, records("gc1", "page1"));
    capture.landed(false, records("a2"));
    // A replace holding the records after the checkpoint it keeps, whatever they are, and its own
    capture.landed(true, records("page1", "a2", "c1"));

    assertThat(names(capture)).containsExactly("a1", "gc1", "page1", "a2", "c1");
    assertThat(capture.copies()).isEqualTo(2);
  }
}
