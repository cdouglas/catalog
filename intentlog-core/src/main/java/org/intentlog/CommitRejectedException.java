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

/**
 * The commit did not take effect, and never will: its record was rejected where it landed, or
 * none of its writes can have landed.
 */
public class CommitRejectedException extends RuntimeException {

  /** Why the commit was rejected. */
  public enum Reason {
    /** Its preconditions do not hold on {@link #state()}, the state it lost a race to. */
    CONFLICT,
    /**
     * Its id is at or below the committed set's horizon, so replay rejects its record, and no write
     * of it may have landed before: no copy of it applied, and none can. The intention may be
     * committed again, under a new id, on {@link #state()}.
     */
    BEYOND_HORIZON,
    /**
     * Its id is at or below the committed set's floor, and its record did not apply before the
     * floor passed it (the page that holds the ids there lacks it, or none can hold it): replay
     * rejects its record from then on. A commit slower than the admission window, or minted on a
     * clock behind a compactor's by more than it (docs/COMMITTED_PAGING.md). As with {@link
     * #BEYOND_HORIZON}, the intention may be committed again, under a new id, on {@link #state()}.
     */
    BEYOND_FLOOR,
    /** It would create the log, and another writer created it first. */
    CREATE_LOST,
    /** It ran out of attempts, with no write that may have landed. */
    EXHAUSTED,
    /** A write failed before anything was sent, with no earlier write that may have landed. */
    NOT_SENT,
    /**
     * The store refused a write with an error the same request gets again ({@link
     * LogRefusedException}: a client error, such as denied permissions), with no earlier write that
     * may have landed. Nothing landed, and a retry of the commit is refused too until whatever the
     * error names is fixed.
     */
    REFUSED,
    /**
     * Its record is larger than one append stores ({@link Capabilities#maxRecordBytes}), on a log
     * that cannot replace itself. Nothing was sent.
     */
    TOO_LARGE
  }

  private final Reason reason;
  private final transient Object state;
  private final String rejection;

  public CommitRejectedException(Reason reason, Object state, String message, Throwable cause) {
    this(reason, state, message, null, cause);
  }

  public CommitRejectedException(
      Reason reason, Object state, String message, String rejection, Throwable cause) {
    super(rejection != null ? message + " (" + rejection + ")" : message, cause);
    this.reason = reason;
    this.state = state;
    this.rejection = rejection;
  }

  public Reason reason() {
    return reason;
  }

  /**
   * For {@link Reason#CONFLICT}, why the commit's intention does not hold on {@link #state()}, as
   * it explains it ({@link Intention#explain}); else, or if it cannot say, null.
   */
  public String rejection() {
    return rejection;
  }

  /**
   * For {@link Reason#CONFLICT} and {@link Reason#CREATE_LOST}, the state the commit lost to (the
   * {@link Replica} of a fresh read), for the caller to explain the conflict; for {@link
   * Reason#BEYOND_HORIZON} and {@link Reason#BEYOND_FLOOR}, the read that found the commit's id
   * passed, whose floor a commit of the intention again mints its id above; else null.
   */
  @SuppressWarnings("unchecked")
  public <S> Replica<S> state() {
    return (Replica<S>) state;
  }
}
