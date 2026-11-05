# R0: Tail-Based Compaction Trigger and Checkpoint Memoization — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stop an inline-ML catalog whose checkpoint exceeds `max.append.size` from CAS-ing the whole object on every commit, by measuring the compaction size trigger against the records after the checkpoint (not the whole object), and cut per-compaction CPU by reusing unchanged tables' encodings.

**Architecture:** Two independent, defaulted-on knobs in `../catalog` (fileio-catalog). (a) `SizeBasis` (`TAIL`/`OBJECT`) chooses which byte count `LogRuntime` passes to `CompactionPolicy.due`: `OBJECT` keeps today's whole-object `tail.bytes()`; `TAIL` sums the `LogView`'s records after the checkpoint. The size split is derived from the `LogView` a replica already holds — no `LogTail` SPI change. (b) `checkpointMemoize` threads into `StateMachine.encodeCheckpoint` so a compaction reuses unchanged tables' encoded bytes. Both are surfaced as `LogCatalogProperties` named exactly as `../catalog-bench`'s `FileIOSut` already sets them.

**Tech Stack:** Java, Maven, JUnit5 + AssertJ, protobuf (`ProtoCodec`/`InlineDeltaCodec`), the intention-log modules `intentlog-core` / `intentlog-fileio` / `intentlog-memory`, `iceberg-fileio-catalog`.

**Spec:** `docs/superpowers/specs/2026-11-04-r0-tail-compaction-trigger-design.md`

**Design refinements made while reading the code (vs. the spec):**
- The spec proposed `LogTail.bytesAfterCheckpoint()`. But `LogTail` is opaque and holds only the whole-object length; the checkpoint/tail split is known only at the `LogView` level (`checkpoint()` + `records()`). So tail-only bytes are computed from the `LogView` the `Replica` already carries (`Replica.view()`), keeping the change inside `LogRuntime` + `RuntimeConfig` and leaving the `LogTail` SPI and both providers untouched. (Resolves the spec's SPI churn.)
- Memoization lives at the `StateMachine.encodeCheckpoint(state)` seam (spec open question 1).

**Branch:** Create a new branch off `main` in `../catalog`. (Note: the spec doc was committed on `dritter_admissibility-roadmap`; the implementation branches from `main`.)

---

## File Structure

| File | Module | Responsibility | Change |
|---|---|---|---|
| `intentlog-core/.../SizeBasis.java` | core | the enum `TAIL`/`OBJECT` | create |
| `intentlog-core/.../RuntimeConfig.java` | core | carry `SizeBasis sizeBasis` + `boolean checkpointMemoize` | modify |
| `intentlog-core/.../LogRuntime.java` | core | choose size by basis at the two `due()` sites; pass memoize flag to `encodeCheckpoint` | modify |
| `intentlog-core/.../StateMachine.java` | core | `encodeCheckpoint` overload taking a memoize flag + per-encode memo | modify |
| `intentlog-core/.../CompactionPolicy.java` | core | (unchanged signature; doc note only) | modify (doc) |
| `iceberg-fileio-catalog/.../CatalogStateMachine.java` | catalog | honor the memoize flag: reuse unchanged tables' encoded bytes | modify |
| `iceberg-fileio-catalog/.../LogCatalogProperties.java` | catalog | parse `MAX_APPEND_SIZE_BASIS`, `CHECKPOINT_MEMOIZE` into `RuntimeConfig` | modify |
| `intentlog-core/src/test/.../TestLogRuntime.java` | core | basis decision + tail-size regression | modify |
| `iceberg-fileio-catalog/src/test/.../CheckpointRoundTrip.java` | catalog | memoized == fresh encode, byte-identical | modify |
| `iceberg-fileio-catalog/src/test/.../TestProtoCommitKnobs.java` | catalog | property parsing + defaults | modify |
| `docs/CHECKPOINT_PLAN.md` | catalog | R0 plan + forward pointer to D14 | create |
| `docs/errata.md` | catalog | add D19 | modify |

---

## Task 0: Branch

- [ ] **Step 1: Cut the implementation branch from `main`**

```bash
cd ../catalog
git fetch origin
git switch main
git switch -c r0-tail-compaction-trigger
```

Expected: `Switched to a new branch 'r0-tail-compaction-trigger'`.

- [ ] **Step 2: Confirm the starting state lacks the knobs (sanity)**

```bash
grep -c "MAX_APPEND_SIZE_BASIS\|CHECKPOINT_MEMOIZE" iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalogProperties.java
```

Expected: `0`.

---

## Task 1: `SizeBasis` enum

**Files:**
- Create: `intentlog-core/src/main/java/org/intentlog/SizeBasis.java`

- [ ] **Step 1: Create the enum**

```java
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

/** What a compaction size trigger measures: the records after the checkpoint, or the whole object. */
public enum SizeBasis {
  /** The records after the checkpoint — what a replica-holding replayer re-reads. The default. */
  TAIL,
  /** The whole object, checkpoint included — the behaviour before this knob (errata D19). */
  OBJECT;

  /** The basis named (case-insensitive): {@code tail} or {@code object}. */
  public static SizeBasis of(String name) {
    switch (name.toLowerCase(java.util.Locale.ROOT)) {
      case "tail":
        return TAIL;
      case "object":
        return OBJECT;
      default:
        throw new IllegalArgumentException("Unknown size basis: " + name + " (tail, object)");
    }
  }
}
```

- [ ] **Step 2: Compile the module**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core compile`
Expected: BUILD SUCCESS.

- [ ] **Step 3: Commit**

```bash
git add intentlog-core/src/main/java/org/intentlog/SizeBasis.java
git commit -m "intentlog-core: SizeBasis (tail/object) for the compaction size trigger"
```

---

## Task 2: `RuntimeConfig` carries the two knobs

**Files:**
- Modify: `intentlog-core/src/main/java/org/intentlog/RuntimeConfig.java`

- [ ] **Step 1: Add the two record components and defaults**

Change the record header and the `of(...)` factory. The current record is:

```java
public record RuntimeConfig(
    int maxAttempts,
    int maxThrottleAttempts,
    long throttleMinWaitMs,
    long raceMinWaitMs,
    long committedRetentionMs,
    CompactionPolicy compaction,
    Duration visibilityWait,
    LongSupplier clockMs) {
```

Replace it with (two new trailing components, so the existing positional `new RuntimeConfig(...)` call in `TestLogRuntime` is updated in Task 7):

```java
public record RuntimeConfig(
    int maxAttempts,
    int maxThrottleAttempts,
    long throttleMinWaitMs,
    long raceMinWaitMs,
    long committedRetentionMs,
    CompactionPolicy compaction,
    Duration visibilityWait,
    LongSupplier clockMs,
    SizeBasis sizeBasis,
    boolean checkpointMemoize) {

  public static final int DEFAULT_MAX_ATTEMPTS = 10;
  public static final int DEFAULT_MAX_THROTTLE_ATTEMPTS = 8;

  /** The default size basis: the records after the checkpoint (errata D19). */
  public static final SizeBasis DEFAULT_SIZE_BASIS = SizeBasis.TAIL;

  /** Checkpoints reuse unchanged tables' encodings by default. */
  public static final boolean DEFAULT_CHECKPOINT_MEMOIZE = true;

  /** The defaults, with the given compaction policy, retention, and throttle and race backoffs. */
  public static RuntimeConfig of(
      CompactionPolicy compaction, long committedRetentionMs, long throttleMinWaitMs,
      long raceMinWaitMs) {
    return new RuntimeConfig(
        DEFAULT_MAX_ATTEMPTS,
        DEFAULT_MAX_THROTTLE_ATTEMPTS,
        throttleMinWaitMs,
        raceMinWaitMs,
        committedRetentionMs,
        compaction,
        Duration.ZERO,
        System::currentTimeMillis,
        DEFAULT_SIZE_BASIS,
        DEFAULT_CHECKPOINT_MEMOIZE);
  }

  /** The defaults plus an explicit size basis and memoize flag. */
  public static RuntimeConfig of(
      CompactionPolicy compaction, long committedRetentionMs, long throttleMinWaitMs,
      long raceMinWaitMs, SizeBasis sizeBasis, boolean checkpointMemoize) {
    return new RuntimeConfig(
        DEFAULT_MAX_ATTEMPTS,
        DEFAULT_MAX_THROTTLE_ATTEMPTS,
        throttleMinWaitMs,
        raceMinWaitMs,
        committedRetentionMs,
        compaction,
        Duration.ZERO,
        System::currentTimeMillis,
        sizeBasis,
        checkpointMemoize);
  }
}
```

Leave the existing Javadoc `@param` block in place and add two lines to it:

```java
 * @param sizeBasis what the compaction size trigger measures (tail, the default, or object)
 * @param checkpointMemoize whether a checkpoint reuses unchanged tables' encoded bytes
```

- [ ] **Step 2: Compile**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core compile`
Expected: BUILD SUCCESS. (Test compile will break until Task 7 — that is expected; do not run tests yet.)

- [ ] **Step 3: Commit**

```bash
git add intentlog-core/src/main/java/org/intentlog/RuntimeConfig.java
git commit -m "intentlog-core: RuntimeConfig carries sizeBasis and checkpointMemoize"
```

---

## Task 3: `LogRuntime` chooses size by basis

**Files:**
- Modify: `intentlog-core/src/main/java/org/intentlog/LogRuntime.java` (the two `due()` sites at ~`:246` and ~`:525`)

- [ ] **Step 1: Add a private helper that computes the size the policy compares**

Add this method to `LogRuntime` (near the `commit` method):

```java
  /** The bytes the size trigger compares, by the configured basis: the tail, or the whole object. */
  private long compactionBytes(Replica<S> replica) {
    if (config.sizeBasis() == SizeBasis.OBJECT) {
      return replica.tail().bytes();
    }
    LogView view = replica.view();
    if (view == null) {
      // No view held (e.g. a freshly created log): the tail is all there is after the checkpoint.
      return replica.tail().bytes();
    }
    long bytes = 0;
    for (byte[] record : view.records()) {
      bytes += record.length;
    }
    return bytes;
  }
```

- [ ] **Step 2: Use the helper at the post-commit site (~`:246`)**

Current:

```java
        if (config.compaction().due(landed.intentionRecords(), landed.tail().bytes(), 0)) {
```

Replace with:

```java
        if (config.compaction().due(landed.intentionRecords(), compactionBytes(landed), 0)) {
```

- [ ] **Step 3: Use the helper at the attempt-loop site (~`:525`)**

Current:

```java
                      || config.compaction().due(current.intentionRecords(), bytes(tail),
                          record.length));
```

Replace with:

```java
                      || config.compaction().due(current.intentionRecords(),
                          compactionBytes(current), record.length));
```

Note: `current` is the `Replica<S>` in scope at that site (`this.current = base;` in the `Commit` constructor, reassigned on `adopt`). `bytes(tail)` was a helper that returned `tail.bytes()`; it may now be unused — if the compiler warns it is unused, delete the private `bytes(LogTail)` helper in the same commit.

- [ ] **Step 4: Compile**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core compile`
Expected: BUILD SUCCESS.

- [ ] **Step 5: Commit**

```bash
git add intentlog-core/src/main/java/org/intentlog/LogRuntime.java
git commit -m "intentlog-core: compaction size trigger measures the tail, not the whole object"
```

---

## Task 4: `StateMachine.encodeCheckpoint` takes a memoize flag

**Files:**
- Modify: `intentlog-core/src/main/java/org/intentlog/StateMachine.java`
- Modify: `intentlog-core/src/main/java/org/intentlog/LogRuntime.java` (call sites of `encodeCheckpoint`)

- [ ] **Step 1: Read the current `encodeCheckpoint` declaration**

Run: `cd ../catalog && grep -n "encodeCheckpoint\|decodeCheckpoint\|interface StateMachine\|Builder" intentlog-core/src/main/java/org/intentlog/StateMachine.java`
Expected: shows `byte[] encodeCheckpoint(S state);` (note its exact signature before editing).

- [ ] **Step 2: Add a default overload that accepts the memoize flag**

In `StateMachine`, below the existing `byte[] encodeCheckpoint(S state);`, add:

```java
  /**
   * Encodes {@code state} as a checkpoint, optionally reusing the encodings of parts unchanged
   * since the last checkpoint this machine wrote ({@code memoize}). A machine that does not memoize
   * ignores the flag; the default delegates to {@link #encodeCheckpoint(Object)}.
   */
  default byte[] encodeCheckpoint(S state, boolean memoize) {
    return encodeCheckpoint(state);
  }
```

- [ ] **Step 3: Route `LogRuntime`'s compaction encode through the flag**

Run: `cd ../catalog && grep -n "encodeCheckpoint(" intentlog-core/src/main/java/org/intentlog/LogRuntime.java`
Expected: shows the call(s) inside `compact()` / `checkpoint()` and the one in `check(...)` at ~`:372`.

For the call that writes the checkpoint a compaction stores (inside `compact()`/`checkpoint()`), change:

```java
machine.encodeCheckpoint(state)
```

to:

```java
machine.encodeCheckpoint(state, config.checkpointMemoize())
```

Leave the `check(...)` comparison call at ~`:372` as `machine.encodeCheckpoint(a.state())` (no flag): it is an equality oracle and must use the canonical, non-memoized form.

- [ ] **Step 4: Compile**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core compile`
Expected: BUILD SUCCESS.

- [ ] **Step 5: Commit**

```bash
git add intentlog-core/src/main/java/org/intentlog/StateMachine.java intentlog-core/src/main/java/org/intentlog/LogRuntime.java
git commit -m "intentlog-core: encodeCheckpoint accepts a memoize flag (default: no-op)"
```

---

## Task 5: `CatalogStateMachine` honors the memoize flag

**Files:**
- Modify: `iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogStateMachine.java`

- [ ] **Step 1: Locate the checkpoint encode path**

Run: `cd ../catalog && grep -n "encodeCheckpoint\|class CatalogStateMachine\|ProtoCodec\|InlineDeltaCodec\|encode" iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogStateMachine.java`
Expected: shows `encodeCheckpoint(CatalogState state)` and the per-table encode it calls.

- [ ] **Step 2: Add the memoizing overload**

Implement `encodeCheckpoint(CatalogState state, boolean memoize)`. Keep a per-machine cache keyed by table identity and the metadata version the last checkpoint encoded, holding the encoded bytes. On `memoize`, reuse a cached entry when the table's `(identifier, metadataVersion)` is unchanged; otherwise encode fresh and update the cache. On `!memoize`, encode fresh and do not consult the cache. The key must include the codec version so a codec change invalidates every entry.

Concretely (adapt field/method names to the file as read in Step 1 — `tableEncoding` stands for the existing per-table encode call):

```java
  // Per-table encoded checkpoint bytes, reused across checkpoints when the table is unchanged.
  // Keyed by table identity; the value pairs the metadata version it encoded with its bytes.
  private final java.util.Map<TableIdentifier, long[]> memoVersions = new java.util.HashMap<>();
  private final java.util.Map<TableIdentifier, byte[]> memoBytes = new java.util.HashMap<>();
  private static final long CODEC_VERSION = 1L; // bump with any change to the table wire format

  @Override
  public byte[] encodeCheckpoint(CatalogState state, boolean memoize) {
    if (!memoize) {
      return encodeCheckpoint(state); // the canonical, non-memoized form
    }
    // Build the checkpoint, substituting cached per-table bytes for unchanged tables.
    CheckpointBuilder out = newCheckpointBuilder(state); // namespaces, horizon, etc. as encodeCheckpoint does
    java.util.Set<TableIdentifier> live = new java.util.HashSet<>();
    for (TableEntry e : state.tables()) {
      TableIdentifier id = e.identifier();
      live.add(id);
      long version = e.metadataVersion();
      long[] seen = memoVersions.get(id);
      byte[] bytes;
      if (seen != null && seen[0] == version && seen[1] == CODEC_VERSION) {
        bytes = memoBytes.get(id);
      } else {
        bytes = tableEncoding(e); // the fresh per-table encode encodeCheckpoint already uses
        memoVersions.put(id, new long[] {version, CODEC_VERSION});
        memoBytes.put(id, bytes);
      }
      out.addTable(id, bytes);
    }
    memoVersions.keySet().retainAll(live); // drop dropped tables
    memoBytes.keySet().retainAll(live);
    return out.finish();
  }
```

If the current `encodeCheckpoint(CatalogState)` does not already expose a `CheckpointBuilder`/per-table seam (`newCheckpointBuilder`, `tableEncoding`, `addTable`, `finish`), refactor `encodeCheckpoint(CatalogState)` to call those helpers first, in this same task, so both the memoized and non-memoized paths share one table-encoding routine (DRY). The non-memoized path stays byte-for-byte what it was — Task 8 verifies this.

- [ ] **Step 3: Compile the catalog module**

Run: `cd ../catalog && mvn -o -q -pl iceberg-fileio-catalog compile`
Expected: BUILD SUCCESS.

- [ ] **Step 4: Commit**

```bash
git add iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/CatalogStateMachine.java
git commit -m "iceberg-fileio-catalog: memoize unchanged tables' encodings when checkpointing"
```

---

## Task 6: `LogCatalogProperties` parses the two knobs

**Files:**
- Modify: `iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalogProperties.java`

- [ ] **Step 1: Add the two property constants**

After the `MAX_APPEND_SIZE` block (~`:49`), add:

```java
  /**
   * What {@link #MAX_APPEND_SIZE} bounds: {@code tail} (the records after the checkpoint, the
   * default) or {@code object} (the whole catalog object, checkpoint included — the behaviour
   * before errata D19, which an inline-ML checkpoint past the size turns into a CAS on every
   * commit). See {@code docs/CHECKPOINT_PLAN.md}.
   */
  public static final String MAX_APPEND_SIZE_BASIS = "fileio.catalog.max.append.size.basis";
  public static final String DEFAULT_MAX_APPEND_SIZE_BASIS = "tail";

  /**
   * Whether a checkpoint reuses the encoded bytes of tables unchanged since the last one it wrote.
   * Default: true. Cuts the per-compaction CPU and garbage that grow with the catalog.
   */
  public static final String CHECKPOINT_MEMOIZE = "fileio.catalog.checkpoint.memoize";
  public static final boolean DEFAULT_CHECKPOINT_MEMOIZE = true;
```

- [ ] **Step 2: Parse them in `runtimeConfig(Map)`**

Current `runtimeConfig(Map<String,String>)` (~`:120`):

```java
  public static RuntimeConfig runtimeConfig(Map<String, String> properties) {
    return runtimeConfig(
        intProperty(properties, MAX_APPEND_COUNT, DEFAULT_MAX_APPEND_COUNT),
        longProperty(properties, MAX_APPEND_SIZE, DEFAULT_MAX_APPEND_SIZE),
        longProperty(properties, COMMITTED_RETENTION_MS, DEFAULT_COMMITTED_RETENTION_MS),
        longProperty(properties, THROTTLE_MIN_WAIT_MS, DEFAULT_THROTTLE_MIN_WAIT_MS),
        longProperty(properties, RACE_MIN_WAIT_MS, DEFAULT_RACE_MIN_WAIT_MS));
  }
```

Replace with:

```java
  public static RuntimeConfig runtimeConfig(Map<String, String> properties) {
    String basis = properties == null
        ? DEFAULT_MAX_APPEND_SIZE_BASIS
        : properties.getOrDefault(MAX_APPEND_SIZE_BASIS, DEFAULT_MAX_APPEND_SIZE_BASIS);
    boolean memoize = booleanProperty(properties, CHECKPOINT_MEMOIZE, DEFAULT_CHECKPOINT_MEMOIZE);
    return runtimeConfig(
        intProperty(properties, MAX_APPEND_COUNT, DEFAULT_MAX_APPEND_COUNT),
        longProperty(properties, MAX_APPEND_SIZE, DEFAULT_MAX_APPEND_SIZE),
        longProperty(properties, COMMITTED_RETENTION_MS, DEFAULT_COMMITTED_RETENTION_MS),
        longProperty(properties, THROTTLE_MIN_WAIT_MS, DEFAULT_THROTTLE_MIN_WAIT_MS),
        longProperty(properties, RACE_MIN_WAIT_MS, DEFAULT_RACE_MIN_WAIT_MS),
        org.intentlog.SizeBasis.of(basis),
        memoize);
  }
```

- [ ] **Step 3: Extend the explicit `runtimeConfig(...)` overload to thread the two values**

Current overload (~`:135`) ends with:

```java
    return RuntimeConfig.of(
        CompactionPolicy.limits(maxAppendCount, maxAppendSize),
        committedRetentionMs,
        throttleMinWaitMs,
        raceMinWaitMs);
  }
```

Change its signature to add the two parameters and pass them through:

```java
  public static RuntimeConfig runtimeConfig(
      int maxAppendCount, long maxAppendSize, long committedRetentionMs, long throttleMinWaitMs,
      long raceMinWaitMs, org.intentlog.SizeBasis sizeBasis, boolean checkpointMemoize) {
    Preconditions.checkArgument(maxAppendCount >= 0,
        "maxAppendCount must be >= 0, got %s", maxAppendCount);
    Preconditions.checkArgument(maxAppendSize >= 0,
        "maxAppendSize must be >= 0, got %s", maxAppendSize);
    Preconditions.checkArgument(committedRetentionMs >= 0,
        "committedRetentionMs must be >= 0, got %s", committedRetentionMs);
    Preconditions.checkArgument(throttleMinWaitMs >= 0,
        "throttleMinWaitMs must be >= 0, got %s", throttleMinWaitMs);
    Preconditions.checkArgument(raceMinWaitMs >= 0,
        "raceMinWaitMs must be >= 0, got %s", raceMinWaitMs);
    return RuntimeConfig.of(
        CompactionPolicy.limits(maxAppendCount, maxAppendSize),
        committedRetentionMs,
        throttleMinWaitMs,
        raceMinWaitMs,
        sizeBasis,
        checkpointMemoize);
  }
```

- [ ] **Step 4: Add the `booleanProperty` helper if absent**

Run: `cd ../catalog && grep -n "booleanProperty\|intProperty\|longProperty" iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalogProperties.java`
If `booleanProperty` is absent, add it beside `intProperty`:

```java
  private static boolean booleanProperty(Map<String, String> properties, String key, boolean dflt) {
    String val = properties == null ? null : properties.get(key);
    return val != null ? Boolean.parseBoolean(val) : dflt;
  }
```

- [ ] **Step 5: Compile**

Run: `cd ../catalog && mvn -o -q -pl iceberg-fileio-catalog compile`
Expected: BUILD SUCCESS.

- [ ] **Step 6: Commit**

```bash
git add iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalogProperties.java
git commit -m "iceberg-fileio-catalog: parse max.append.size.basis and checkpoint.memoize"
```

---

## Task 7: Regression test — the basis decision (the bottleneck)

**Files:**
- Modify: `intentlog-core/src/test/java/org/intentlog/TestLogRuntime.java`

- [ ] **Step 1: Fix the existing positional `RuntimeConfig` constructor call**

The `config(...)` helper at ~`:45` uses the positional constructor, now two components longer. Change:

```java
  private static RuntimeConfig config(int maxRecords, long retentionMs, long raceMinWaitMs) {
    return new RuntimeConfig(4, 3, 0L, raceMinWaitMs, retentionMs,
        CompactionPolicy.limits(maxRecords, 1 << 20), java.time.Duration.ZERO,
        System::currentTimeMillis);
  }
```

to:

```java
  private static RuntimeConfig config(int maxRecords, long retentionMs, long raceMinWaitMs) {
    return config(maxRecords, retentionMs, raceMinWaitMs, SizeBasis.TAIL, 1 << 20);
  }

  private static RuntimeConfig config(
      int maxRecords, long retentionMs, long raceMinWaitMs, SizeBasis basis, long maxBytes) {
    return new RuntimeConfig(4, 3, 0L, raceMinWaitMs, retentionMs,
        CompactionPolicy.limits(maxRecords, maxBytes), java.time.Duration.ZERO,
        System::currentTimeMillis, basis, true);
  }
```

Add `import` for `org.intentlog.SizeBasis` (same package — no import needed; `SizeBasis` is in `org.intentlog`).

- [ ] **Step 2: Write the failing regression test**

Add to `TestLogRuntime` a test that a large checkpoint with a small tail compacts every commit under `OBJECT` but appends under `TAIL`. Use the scripted log's recorded `calls` (the existing tests assert on `log.calls` containing `"replace"` for a compaction and `"append"` for an append). Adapt `scriptedLogWithLargeCheckpoint(...)` to the file's existing scripted-log helper (seen as `log` with a `calls` list):

```java
  @Test
  void objectBasisCompactsOnACheckpointPastTheSize_tailDoesNot() {
    // A checkpoint already larger than maxBytes, with a tiny tail (one small record).
    long maxBytes = 1024;
    byte[] bigCheckpoint = new byte[(int) maxBytes * 4];
    byte[] smallRecord = new byte[8];

    // OBJECT: tail.bytes() (checkpoint + tail) > maxBytes -> the next commit must replace.
    ScriptedLog objectLog = scriptedLog(bigCheckpoint, List.of(smallRecord));
    LogRuntime<?, ?, ?> objectRt = runtime(objectLog, config(1000, 0L, 0L, SizeBasis.OBJECT, maxBytes));
    commit(objectRt, objectRt.read(), "k");
    assertThat(objectLog.calls).contains("replace");

    // TAIL: the records after the checkpoint (~8 bytes) are far below maxBytes -> append.
    ScriptedLog tailLog = scriptedLog(bigCheckpoint, List.of(smallRecord));
    LogRuntime<?, ?, ?> tailRt = runtime(tailLog, config(1000, 0L, 0L, SizeBasis.TAIL, maxBytes));
    commit(tailRt, tailRt.read(), "k");
    assertThat(tailLog.calls).contains("append").doesNotContain("replace");
  }
```

If the file's scripted log is not named `ScriptedLog`/`scriptedLog(...)`, use the one it provides (Step 1 of Task 7 shows the `log` field and its `calls` list already exist); construct one pre-loaded with `bigCheckpoint` + one record. The assertion contract is the point: `OBJECT` → a `replace` (compaction/CAS); `TAIL` → an `append`, no `replace`.

- [ ] **Step 3: Run it to verify it fails against the pre-Task-3 behaviour**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core test -Dtest=TestLogRuntime#objectBasisCompactsOnACheckpointPastTheSize_tailDoesNot`
Expected: with Tasks 1–3 already committed, this should PASS. To confirm the test is meaningful, temporarily force `SizeBasis.OBJECT` in `compactionBytes` and re-run — the `TAIL` assertion must then FAIL. Revert the temporary change.

- [ ] **Step 4: Run the whole class**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core test -Dtest=TestLogRuntime`
Expected: all green (the `config(...)` fix keeps the other tests compiling and passing).

- [ ] **Step 5: Commit**

```bash
git add intentlog-core/src/test/java/org/intentlog/TestLogRuntime.java
git commit -m "intentlog-core: test the tail vs object basis compaction decision"
```

---

## Task 8: Memoization is byte-identical

**Files:**
- Modify: `iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CheckpointRoundTrip.java`

- [ ] **Step 1: Read the existing round-trip test to match its state builders**

Run: `cd ../catalog && grep -n "encodeCheckpoint\|decodeCheckpoint\|CatalogState\|@Test\|void " iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CheckpointRoundTrip.java | head -30`
Expected: shows how a `CatalogState` with tables is built and round-tripped.

- [ ] **Step 2: Write the failing test — memoized equals fresh, unchanged table reused**

Add (adapting `stateWithTables(...)` / `mutateTable(...)` to the file's builders):

```java
  @Test
  void memoizedCheckpointEqualsFreshEncode() {
    CatalogStateMachine machine = new CatalogStateMachine();
    CatalogState state = stateWithTables(3);

    byte[] fresh = machine.encodeCheckpoint(state);
    byte[] memoized = machine.encodeCheckpoint(state, true);
    assertThat(memoized).isEqualTo(fresh);
  }

  @Test
  void memoizedReencodesOnlyChangedTables() {
    CatalogStateMachine machine = new CatalogStateMachine();
    CatalogState s1 = stateWithTables(3);
    machine.encodeCheckpoint(s1, true); // warm the memo

    CatalogState s2 = mutateTable(s1, 0); // table 0 changes; 1 and 2 unchanged
    byte[] memoized = machine.encodeCheckpoint(s2, true);
    byte[] fresh = machine.encodeCheckpoint(s2); // canonical
    assertThat(memoized).isEqualTo(fresh); // byte-identical regardless of reuse

    CatalogState s3 = stateWithTables(3); // decode must round-trip
    assertThat(machine.decodeCheckpoint(machine.encodeCheckpoint(s3, true)))
        .isEqualTo(machine.decodeCheckpoint(machine.encodeCheckpoint(s3)));
  }
```

- [ ] **Step 3: Run to verify**

Run: `cd ../catalog && mvn -o -q -pl iceberg-fileio-catalog test -Dtest=CheckpointRoundTrip`
Expected: PASS (Task 5 made the memoized path byte-identical). If `memoizedCheckpointEqualsFreshEncode` fails, the memo substitution diverged from the canonical encode — fix Task 5's `tableEncoding`/`addTable` ordering so the bytes match exactly.

- [ ] **Step 4: Commit**

```bash
git add iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/CheckpointRoundTrip.java
git commit -m "iceberg-fileio-catalog: test memoized checkpoint is byte-identical to fresh"
```

---

## Task 9: Property parsing and defaults

**Files:**
- Modify: `iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoCommitKnobs.java`

- [ ] **Step 1: Read the existing knob test's style**

Run: `cd ../catalog && grep -n "runtimeConfig\|@Test\|assertThat\|Map.of\|MAX_APPEND" iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoCommitKnobs.java | head`

- [ ] **Step 2: Write the tests**

```java
  @Test
  void defaultsAreTailAndMemoizeOn() {
    RuntimeConfig config = LogCatalogProperties.runtimeConfig(java.util.Map.of());
    assertThat(config.sizeBasis()).isEqualTo(SizeBasis.TAIL);
    assertThat(config.checkpointMemoize()).isTrue();
  }

  @Test
  void parsesBasisAndMemoize() {
    RuntimeConfig config = LogCatalogProperties.runtimeConfig(java.util.Map.of(
        LogCatalogProperties.MAX_APPEND_SIZE_BASIS, "object",
        LogCatalogProperties.CHECKPOINT_MEMOIZE, "false"));
    assertThat(config.sizeBasis()).isEqualTo(SizeBasis.OBJECT);
    assertThat(config.checkpointMemoize()).isFalse();
  }

  @Test
  void rejectsUnknownBasis() {
    assertThatThrownBy(() -> LogCatalogProperties.runtimeConfig(java.util.Map.of(
        LogCatalogProperties.MAX_APPEND_SIZE_BASIS, "whole")))
        .isInstanceOf(IllegalArgumentException.class);
  }
```

Add imports: `org.intentlog.RuntimeConfig`, `org.intentlog.SizeBasis`, and (if not present) `static org.assertj.core.api.Assertions.assertThatThrownBy`.

- [ ] **Step 3: Run**

Run: `cd ../catalog && mvn -o -q -pl iceberg-fileio-catalog test -Dtest=TestProtoCommitKnobs`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io/TestProtoCommitKnobs.java
git commit -m "iceberg-fileio-catalog: test basis/memoize parsing and defaults"
```

---

## Task 10: Invariant suites still pass

**Files:** none (verification only)

- [ ] **Step 1: Run the core and catalog test suites**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core,iceberg-fileio-catalog test`
Expected: BUILD SUCCESS. In particular the `CommitProtocol` fuzzer and `TestMultiWriterProperties` pass with the new defaults (`TAIL` + memoize), since compaction is an optimization and the committed state is unchanged.

- [ ] **Step 2: If any suite needs a store/Docker it cannot reach here, record which were skipped**

Run: `cd ../catalog && mvn -o -q -pl intentlog-core,iceberg-fileio-catalog test | tail -40`
Expected: note any `Tests run: ... Skipped:` lines (cloud `CatalogTests`/`CatalogTransactionTests` on real stores run elsewhere per `docs/COMPAT.md`). No failures.

- [ ] **Step 3: Commit nothing (verification task); proceed only if green**

---

## Task 11: Docs — `CHECKPOINT_PLAN.md` and errata D19

**Files:**
- Create: `docs/CHECKPOINT_PLAN.md`
- Modify: `docs/errata.md`

- [ ] **Step 1: Write `docs/CHECKPOINT_PLAN.md`**

```markdown
# Checkpoint plan

## R0 (2026-11): the compaction size trigger measures the tail, not the whole object

`CompactionPolicy.limits(maxRecords, maxBytes)` decides append-vs-CAS by
`records >= maxRecords || bytes + recordBytes > maxBytes`. Before R0, `bytes` was the whole
catalog object (`LogTail.bytes()`, checkpoint included). An inline-ML table stores each snapshot's
manifest list whole (errata D18), so its checkpoint grows with the snapshot count; once the
checkpoint alone passes `max.append.size` (16 MB), the size trigger fires on every commit and each
commit CAS-es the whole object, collapsing single-threaded throughput.

R0 adds two knobs, both defaulted to the fixed behaviour:

- `fileio.catalog.max.append.size.basis` — `tail` (default) measures only the records after the
  checkpoint (what a replica-holding replayer re-reads); `object` is the pre-R0 whole-object
  behaviour, kept for ablation (errata D19). `LogRuntime` computes the tail size from the
  `LogView` a replica carries; `LogTail` is unchanged.
- `fileio.catalog.checkpoint.memoize` — `true` (default) reuses the encoded bytes of tables
  unchanged since the last checkpoint, cutting the per-compaction CPU and garbage that grow with
  the catalog. Byte-identical to a fresh encode (`CheckpointRoundTrip`).

## Forward: the principled fix (errata D14, D18)

R0 is a stopgap. The principled trigger is "compact by cost": compact when the records after the
checkpoint cost a reader more than a compaction, amortized over the commits until the next one,
costs a writer (errata D14). And the checkpoint should stop carrying each manifest list whole
(errata D18). Both are separate work, as is async/pipelined decode of the checkpoint (the
catalog-size-proportional cost), scoped in the R0 design spec.
```

- [ ] **Step 2: Append errata D19**

Run: `cd ../catalog && grep -n "^### D18\|^### D20\|^### D1[0-9]" docs/errata.md`
Insert a `### D19` entry after D18 (before D20 if present), matching the file's style:

```markdown
### D19. The compaction size trigger measured the whole object, not the tail

`CompactionPolicy.limits` compared `max.append.size` against `LogTail.bytes()`, which is the whole
catalog object (checkpoint included). An inline-ML checkpoint past the size (D18) then made every
commit a CAS of the whole object instead of an append, collapsing single-threaded throughput.
Stopgap (R0, `docs/CHECKPOINT_PLAN.md`): a `max.append.size.basis` knob, default `tail`, measures
only the records after the checkpoint; `object` keeps the old behaviour for ablation. The
principled fix is D14's "compact by cost".
```

- [ ] **Step 3: Commit**

```bash
git add docs/CHECKPOINT_PLAN.md docs/errata.md
git commit -m "docs: CHECKPOINT_PLAN R0 and errata D19 (tail-based size trigger)"
```

---

## Task 12: Build the full reactor and confirm the benchmark classpath is unchanged

**Files:** none (verification)

- [ ] **Step 1: Install the modules the benchmark depends on**

Run:
```bash
cd ../catalog && mvn -o -q install -DskipTests -pl intentlog-core,intentlog-fileio,intentlog-memory,intentlog-testkit,iceberg-fileio-catalog -am
```
Expected: BUILD SUCCESS. (The benchmark's `sut-fileio` consumes `iceberg-fileio-catalog` and its test-jar; this makes the R0 engine available to it. No `catalog-bench` code change — the audited verification section confirms its config, metrics and lab already cover R0.)

- [ ] **Step 2: Sanity — the property names match what the benchmark sets**

Run:
```bash
grep -o "fileio.catalog.max.append.size.basis\|fileio.catalog.checkpoint.memoize" \
  iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io/LogCatalogProperties.java | sort -u
```
Expected: both strings present — identical to `../catalog-bench/sut-fileio/.../FileIOSut.java:103-104`.

---

## Self-Review

- **Spec coverage:** basis knob (Tasks 1–3, 6, 7) ✓; memoize knob (Tasks 4–6, 8, 9) ✓; property names match the benchmark (Tasks 6, 12) ✓; correctness via invariant suites (Task 10) ✓; CHECKPOINT_PLAN + D19 (Task 11) ✓; benchmark needs no change (Task 12) ✓; async decode explicitly out of scope (CHECKPOINT_PLAN forward section) ✓.
- **Open question 1** (where memoization lives) resolved: `StateMachine.encodeCheckpoint(state, memoize)` → `CatalogStateMachine` (Tasks 4–5).
- **Open question 2** (re-tune `max.append.count`): left untouched in R0, per the spec default.
- **Type consistency:** `sizeBasis()` / `checkpointMemoize()` accessors (Task 2) used identically in `LogRuntime` (Task 3), `LogCatalogProperties` (Task 6), and all tests (7, 9); `encodeCheckpoint(S, boolean)` defined in Task 4, overridden in Task 5, exercised in Task 8; `SizeBasis.of` defined in Task 1, used in Task 6.
- **Placeholder scan:** adapt-to-file notes in Tasks 5/7/8 name the exact seam to match and show the full code; no bare TODOs.
