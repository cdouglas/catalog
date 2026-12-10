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
package org.apache.iceberg.io;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.catalog.TableIdentifier;
import org.intentlog.CommittedSet;
import org.intentlog.LogView;
import org.intentlog.Replay;
import org.intentlog.Replica;
import org.intentlog.RuntimeConfig;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;

/**
 * Catalog files as bytes, and catalog logs over an {@link InMemoryAtomicFileIO}, for tests here
 * and in {@code org.apache.iceberg.io.spec}: encoding a state to a file, replaying a file
 * ({@link CatalogStateMachine}, which is package-private), and decoding its checkpoint and
 * records.
 */
public final class CatalogTestSupport {

  /**
   * The log id of a file encoded from a state alone ({@link #encodeFullFile(CatalogState)}):
   * fixed, so that the encoding is a function of the state.
   */
  public static final UUID LOG_ID = UUID.fromString("01890000-0000-7000-8000-000000000000");

  private CatalogTestSupport() {}

  /** A catalog file holding only a checkpoint of {@code state}, of log {@link #LOG_ID}. */
  public static byte[] encodeFullFile(CatalogState state) {
    return encodeFullFile(LOG_ID, CommittedSet.EMPTY, state);
  }

  /** A catalog file holding only a checkpoint of {@code replica}: its log id, ids and state. */
  public static byte[] encodeFullFile(Replica<CatalogState> replica) {
    return encodeFullFile(replica.logId(), replica.committed(), replica.state());
  }

  /**
   * The incarnation of the catalog files tests encode from a state: fixed, so that a file is a
   * function of its state, as its checkpoint is (a live log's replaces draw theirs at random).
   */
  public static final long FILE_INCARNATION = 0x7E57F11EL;

  /** A catalog file holding only a checkpoint of {@code state}, with this log id and ids. */
  public static byte[] encodeFullFile(UUID logId, CommittedSet committed, CatalogState state) {
    return AtomicFileLog.encode(FILE_INCARNATION, checkpoint(logId, committed, state), List.of());
  }

  /** A checkpoint (log.proto LogCheckpoint) of {@code state}, with this log id and ids. */
  public static byte[] checkpoint(UUID logId, CommittedSet committed, CatalogState state) {
    return LogEnvelope.encodeCheckpoint(
        logId, committed.bytes(), CatalogStateMachine.INSTANCE.encodeCheckpoint(state));
  }

  /**
   * The catalog a reader replays from {@code file}: its checkpoint, and the records after it. The
   * replica's tail is the file's length, bound to no object.
   */
  public static Replica<CatalogState> replay(byte[] file) {
    LogView view = AtomicFileLog.decode(file);
    Replay.Result<CatalogState.Builder> result =
        Replay.replay(
            CatalogStateMachine.INSTANCE, view.checkpoint().orElse(null), view.records(), null);
    return new Replica<>(
        result.builder().build(),
        result.committed().build(),
        view.tail(),
        result.intentionRecords(),
        result.logId());
  }

  /** The state a reader replays from {@code file}. */
  public static CatalogState decodeFullFile(byte[] file) {
    return replay(file).state();
  }

  /** The checkpoint of {@code file}, with the committed set and log id the envelope holds. */
  public static LogEnvelope.Checkpoint decodeCheckpointEnvelope(byte[] file) {
    return LogEnvelope.decodeCheckpoint(AtomicFileLog.decode(file).checkpoint().orElseThrow());
  }

  /**
   * The state the checkpoint of {@code file} holds: what replay starts from, before it applies any
   * record.
   */
  public static CatalogState.Builder decodeCheckpoint(byte[] file) {
    return CatalogStateMachine.INSTANCE.decodeCheckpoint(decodeCheckpointEnvelope(file).state());
  }

  /** The checkpoint of {@code file} alone, as a replica: its log id, committed set and state. */
  public static Replica<CatalogState> checkpointOf(byte[] file) {
    LogEnvelope.Checkpoint envelope = decodeCheckpointEnvelope(file);
    return new Replica<>(
        decodeCheckpoint(file).build(),
        CommittedSet.builder().inherit(envelope.committed()).build(),
        null,
        0,
        envelope.logId());
  }

  /** The transaction records of a catalog file, in log order, without its GC and PageOut records. */
  public static List<ProtoCodec.Transaction> decodeRecords(byte[] file) {
    List<ProtoCodec.Transaction> records = new ArrayList<>();
    for (LogEnvelope.Record record : decodeLogRecords(file)) {
      if (record.isIntention()) {
        records.add(ProtoCodec.decodeTransaction(record.id(), record.intention()));
      }
    }
    return records;
  }

  /** Every record of a catalog file, GC records included, in log order. */
  public static List<LogEnvelope.Record> decodeLogRecords(byte[] file) {
    List<LogEnvelope.Record> records = new ArrayList<>();
    for (byte[] record : AtomicFileLog.decode(file).records()) {
      records.add(LogEnvelope.decodeRecord(record));
    }
    return records;
  }

  /**
   * {@code state} as a read of log {@link #LOG_ID} with no committed ids would find it: to stage
   * a transaction on ({@link CatalogMutation}) for its intention. It has no tail, so it cannot be
   * committed.
   */
  public static Replica<CatalogState> replicaOf(CatalogState state) {
    return new Replica<>(state, CommittedSet.EMPTY, null, 0, LOG_ID);
  }

  /** The intention of a transaction staged on {@code state}, by {@code change}. */
  public static ProtoCodec.CatalogIntention intention(
      CatalogState state, java.util.function.Consumer<CatalogMutation> change) {
    CatalogMutation mutation = new CatalogMutation(replicaOf(state));
    change.accept(mutation);
    return mutation.intention();
  }

  /** The catalog in the object at {@code location} of {@code io}, committing by the defaults. */
  public static CatalogLog log(SupportsAtomicOperations io, String location) {
    return log(io, location, Map.of());
  }

  /**
   * The catalog in the object at {@code location} of {@code io}, configured by {@code properties};
   * a lost race is resent at once unless they set a wait.
   */
  public static CatalogLog log(
      SupportsAtomicOperations io, String location, Map<String, String> properties) {
    Map<String, String> withRaces = new java.util.HashMap<>(properties);
    withRaces.putIfAbsent(LogCatalogProperties.RACE_MIN_WAIT_MS, "0");
    return log(io, location, atTheLimits(LogCatalogProperties.runtimeConfig(withRaces)));
  }

  /**
   * {@code config}, its writer compacting after a commit at the limits themselves, not at a point
   * past them it draws: so that tests repeat.
   */
  public static RuntimeConfig atTheLimits(RuntimeConfig config) {
    return config.withCompaction(config.compaction().withDraws(() -> 0.0));
  }

  /** The catalog in the object at {@code location} of {@code io}, with these commit knobs. */
  public static CatalogLog log(
      SupportsAtomicOperations io, String location, int maxAppendCount, long maxAppendSize) {
    return log(io, location, maxAppendCount, maxAppendSize,
        LogCatalogProperties.DEFAULT_COMMITTED_RETENTION_MS);
  }

  /** The catalog in the object at {@code location} of {@code io}, with these commit knobs. */
  public static CatalogLog log(
      SupportsAtomicOperations io, String location, int maxAppendCount, long maxAppendSize,
      long committedRetentionMs) {
    return log(io, location, maxAppendCount, maxAppendSize, committedRetentionMs,
        LogCatalogProperties.DEFAULT_THROTTLE_MIN_WAIT_MS);
  }

  /** The catalog in the object at {@code location} of {@code io}, with these commit knobs. */
  public static CatalogLog log(
      SupportsAtomicOperations io, String location, int maxAppendCount, long maxAppendSize,
      long committedRetentionMs, long throttleMinWaitMs) {
    return log(io, location, atTheLimits(LogCatalogProperties.runtimeConfig(
        maxAppendCount, maxAppendSize, committedRetentionMs, throttleMinWaitMs, 0L)));
  }

  /** The catalog in the object at {@code location} of {@code io}, committing by {@code config}. */
  public static CatalogLog log(
      SupportsAtomicOperations io, String location, RuntimeConfig config) {
    return new CatalogLog(new AtomicFileLog(io, location), config);
  }

  /** The conflict encodings a catalog can be created with, which fuzzers draw from. */
  public static final java.util.List<String> ENCODINGS = LocalCatalogMode.ENCODINGS;

  /** The inline metadata of a new table at {@code location}: one column, unpartitioned. */
  public static byte[] newInlineTable(String location) {
    org.apache.iceberg.Schema schema =
        new org.apache.iceberg.Schema(
            org.apache.iceberg.types.Types.NestedField.required(
                1, "id", org.apache.iceberg.types.Types.LongType.get()));
    return InlineMetadataCodecs.STRUCTURAL.encode(
        org.apache.iceberg.TableMetadata.newTableMetadata(
            schema, org.apache.iceberg.PartitionSpec.unpartitioned(), location, Map.of()));
  }

  /**
   * A view's metadata inline, as a writer that inlines sends it: one version of {@code sql}, its
   * location {@code location} (docs/VIEWS.md V4).
   */
  public static CatalogState.ViewMetadataRef newInlineView(String location, String sql) {
    return InlineViewMetadata.encode(viewMetadata(location, sql));
  }

  /** A view's metadata in the file at {@code metadataLocation}, as a pointer writer sends it. */
  public static CatalogState.ViewMetadataRef pointerView(String metadataLocation) {
    return CatalogState.ViewMetadataRef.location(metadataLocation);
  }

  /** The location an inline view's metadata holds ({@link #newInlineView}); null if pointer. */
  public static String inlineViewLocation(CatalogState state, TableIdentifier view) {
    CatalogState.ViewEntry entry = state.viewEntry(view);
    if (entry == null || !entry.isInline()) {
      return null;
    }
    return InlineViewMetadata.decode(entry.inlineMetadata(), entry.codec, null).location();
  }

  /** An inline view's metadata, as a load decodes it. */
  public static org.apache.iceberg.view.ViewMetadata inlineView(CatalogState.ViewEntry entry) {
    return InlineViewMetadata.decode(entry.inlineMetadata(), entry.codec, null);
  }

  /** A view's metadata: one version of {@code sql} at {@code location}. */
  public static org.apache.iceberg.view.ViewMetadata viewMetadata(String location, String sql) {
    org.apache.iceberg.Schema schema = new org.apache.iceberg.Schema(
        org.apache.iceberg.types.Types.NestedField.optional(
            1, "x", org.apache.iceberg.types.Types.LongType.get()));
    return org.apache.iceberg.view.ViewMetadata.builder()
        .setLocation(location)
        .setCurrentVersion(
            org.apache.iceberg.view.ImmutableViewVersion.builder()
                .versionId(1)
                .schemaId(schema.schemaId())
                .timestampMillis(System.currentTimeMillis())
                .defaultNamespace(org.apache.iceberg.catalog.Namespace.of("ns"))
                .addRepresentations(org.apache.iceberg.view.ImmutableSQLViewRepresentation
                    .builder().dialect("spark").sql(sql).build())
                .build(),
            schema)
        .build();
  }

  /** The codec tag of {@link #newInlineTable}'s metadata. */
  public static byte inlineTableCodec() {
    return InlineMetadataCodecs.STRUCTURAL.tag();
  }

  /**
   * The delta of a commit at {@code lastUpdatedMillis} that sets an inline table's property
   * {@code key} to {@code value}, or removes it if {@code value} is null.
   */
  public static byte[] propertyDelta(String key, String value, long lastUpdatedMillis) {
    return propertyDelta(key, value, lastUpdatedMillis, false);
  }

  /**
   * As {@link #propertyDelta(String, String, long)}, by key if {@code merge} (docs/SPEC.md
   * "Property Changes"), else versioned.
   */
  public static byte[] propertyDelta(
      String key, String value, long lastUpdatedMillis, boolean merge) {
    InlineDeltaCodec.SetPropertiesUpdate update =
        value != null
            ? new InlineDeltaCodec.SetPropertiesUpdate(
                Map.of(key, value), java.util.Set.of(), merge)
            : new InlineDeltaCodec.SetPropertiesUpdate(Map.of(), java.util.Set.of(key), merge);
    return InlineDeltaCodec.encodeDelta(java.util.List.of(update), lastUpdatedMillis);
  }

  /** The delta of a commit at {@code lastUpdatedMillis} that moves an inline table's location. */
  public static byte[] locationDelta(String location, long lastUpdatedMillis) {
    return InlineDeltaCodec.encodeDelta(
        java.util.List.of(new InlineDeltaCodec.SetLocationUpdate(location)), lastUpdatedMillis);
  }

  /** An inline table's metadata as {@code state} holds it; null if it is not inline. */
  public static org.apache.iceberg.TableMetadata inlineMetadata(
      CatalogState state, org.apache.iceberg.catalog.TableIdentifier table) {
    if (!state.isInlineTable(table)) {
      return null;
    }
    return InlineMetadataCodecs.byTag(state.inlineMetadataCodec(state.tableId(table)))
        .decodeFull(state.inlineMetadata(table), "inline://view");
  }
}
