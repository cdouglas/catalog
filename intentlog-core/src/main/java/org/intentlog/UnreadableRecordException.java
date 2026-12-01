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
package org.intentlog;

import java.util.UUID;

/**
 * A record this build cannot replay: its intention does not decode, or judging or applying it
 * threw. Replay fails the read rather than reject the record: a record's frame checks, so the bytes
 * are what its writer wrote, and another engine (a newer build, or one without this one's fault)
 * may apply it, after which the two would hold different states. An operator who knows the record
 * is one no engine can apply may have replay skip it by its id ({@link StateMachine#skips}), on
 * every engine that reads the log.
 */
public final class UnreadableRecordException extends RuntimeException {
  private final UUID recordId;

  public UnreadableRecordException(UUID recordId, RuntimeException cause) {
    super("Cannot replay record " + recordId + ": " + cause
        + " (an operator who knows no engine can apply it may skip it by its id)", cause);
    this.recordId = recordId;
  }

  /** The id of the record replay could not replay. */
  public UUID recordId() {
    return recordId;
  }
}
