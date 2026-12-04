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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.catalogbench.Classpath;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A capture's check ({@link CaptureCheck}) before a benchmark replays it. */
class TestCaptureCheck {

  private static byte[] intention(UUID id) {
    return LogEnvelope.encodeRecord(id, "intention".getBytes(StandardCharsets.UTF_8));
  }

  /** {@code n} intentions of distinct ids, with a GC record after the first. */
  private static List<byte[]> records(int n) {
    List<byte[]> records = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      records.add(intention(UuidV7.newUuidV7()));
      if (i == 0) {
        records.add(LogEnvelope.encodeAdvanceHorizon(1L));
      }
    }
    return records;
  }

  private static Path capture(Path dir, List<byte[]> records, String manifest) throws Exception {
    byte[] checkpoint = LogEnvelope.encodeCheckpoint(UuidV7.newUuidV7(), new byte[0], new byte[0]);
    Files.write(dir.resolve("log.bin"), AtomicFileLog.encode(0L, checkpoint, records));
    Files.writeString(dir.resolve("manifest.json"), manifest);
    return dir;
  }

  private static String manifest(long capturedRecords, String end) {
    return "{\"label\": \"u1-capture\", \"config_hash\": \"05ed98a84f24\","
        + " \"config\": {\"capture_log\": true, \"tables\": 100, \"writers\": 4,"
        + " \"max_records\": 4},"
        + " \"labbook\": {\"code\": {\"code_hash\": \"0123456789abcdef\"}},"
        + " \"summary\": {\"stragglers\": 0, \"captured_records\": " + capturedRecords + ","
        + " \"captured_copies\": 7, \"reached_max_records\": true}, " + end + "}";
  }

  @Test
  void aLogOfDistinctIntentionsHasNoRepeats() {
    CaptureCheck.Counts counts = CaptureCheck.count(records(4));

    assertThat(counts.records()).isEqualTo(5);
    assertThat(counts.intentions()).isEqualTo(4);
    assertThat(counts.duplicates()).isZero();
  }

  @Test
  void anIntentionRepeatingAnEarlierIdIsCounted() {
    List<byte[]> records = records(4);
    records.add(records.get(2)); // a resend of the second intention, after the GC record

    CaptureCheck.Counts counts = CaptureCheck.count(records);

    assertThat(counts.intentions()).isEqualTo(5);
    assertThat(counts.duplicates()).isEqualTo(1);
    assertThat(counts.named()).containsExactly("record 5 repeats record 2");
  }

  @Test
  void aFinishedCaptureWithEveryRecordOncePasses(@TempDir Path dir) throws Exception {
    // captured_copies (the copies a capture dropped) are not in the log, and fail nothing
    Map<String, Object> result =
        CaptureCheck.check(capture(dir, records(4), manifest(5, "\"finished\": \"now\"")));

    assertThat(result.get("problems")).asList().isEmpty();
    assertThat(result).containsEntry("records", 5L).containsEntry("intentions", 4L)
        .containsEntry("other_records", 1L).containsEntry("duplicate_ids", 0L)
        .containsEntry("captured_copies", 7).containsEntry("tables", 100L)
        .containsEntry("capture_code_hash", "0123456789abcdef")
        .containsEntry("code_hash", Classpath.digest());
    assertThat((String) result.get("log_sha256")).hasSize(64);
  }

  @Test
  void aCaptureWithARepeatOrAMiscountFails(@TempDir Path dir) throws Exception {
    List<byte[]> records = records(4);
    records.add(records.get(0));
    Map<String, Object> result =
        CaptureCheck.check(capture(dir, records, manifest(5, "\"finished\": \"now\"")));

    assertThat(result.get("problems")).asList().containsExactly(
        "the log holds 6 records, the manifest counts 5",
        "1 intentions repeat an earlier one's id: record 5 repeats record 0");
  }

  @Test
  void aCaptureThatFailedFails(@TempDir Path dir) throws Exception {
    Map<String, Object> result =
        CaptureCheck.check(capture(dir, records(4), manifest(5, "\"failed\": \"boom\"")));

    assertThat(result.get("problems")).asList()
        .containsExactly("the capture did not finish: boom");
  }
}
