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
package org.intentlog.streams;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.RecordStreamRef;
import org.junit.jupiter.api.Test;

/** The stream log's record in its catalog object (log.proto {@code RecordStreamRef}). */
class TestStreamWire {

  /**
   * A stream record names the stream and its id: a frame of the record's tag and length, then the
   * name's and the id's, in the catalog object.
   */
  @Test
  void aStreamRecordRoundTrips() {
    RecordStreamRef stream = new RecordStreamRef(
        "batavia-0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b", new byte[16]);
    byte[] bytes = LogEnvelope.encodeStream(stream);
    // tag, length; the name's tag, length, bytes; the id's tag, length, bytes
    assertThat(bytes).hasSize(2 + 2 + stream.name().length() + 2 + 16);
    LogEnvelope.Record r = LogEnvelope.decodeRecord(bytes);
    assertThat(r.isProviderRecord()).isTrue();
    assertThat(r.isSegmentRecord() || r.isIntention() || r.isPageOut()).isFalse();
    assertThat(r.stream()).isEqualTo(stream);
    assertThat(r.checkpointThrough()).isNull();
    assertThat(LogEnvelope.decodeRecord(LogEnvelope.encodeCheckpointThrough(new byte[8])).stream())
        .isNull();
  }

  /** A stream record without a name or an id fails the read: no writer sends one. */
  @Test
  void aStreamRecordWithoutANameOrAnIdIsRefused() {
    // LogRecord.stream (field 9, length-delimited: tag 0x4a) holding only an id, then only a name
    assertThatThrownBy(() -> LogEnvelope.decodeRecord(new byte[] {0x4a, 3, 0x12, 1, 7}))
        .hasMessageContaining("names no stream");
    assertThatThrownBy(() -> LogEnvelope.decodeRecord(new byte[] {0x4a, 3, 0x0a, 1, 'x'}))
        .hasMessageContaining("no id");
  }
}
