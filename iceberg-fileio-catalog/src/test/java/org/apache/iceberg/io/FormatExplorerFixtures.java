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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.zip.GZIPOutputStream;
import org.apache.iceberg.GenericPartitionFieldSummary;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestListFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.types.Types;
import org.intentlog.CommittedSet;
import org.intentlog.DedupHorizonExceededException;
import org.intentlog.PagedOutException;
import org.intentlog.Replica;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.CommittedSetCodec;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.PageOut;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Generates the fixtures of the format explorer, {@code docs/format-explorer/index.html}: the
 * schema it decodes with (catalog.proto, parsed by {@link CatalogProto}) and a set of scenarios,
 * each a catalog file with notes.
 *
 * <p>Each scenario's file is built the way a writer builds one. A record holds the intention {@link
 * CatalogMutation#intention} makes for a change to the snapshot its writer read (so
 * creates carry late-bound ids); a CAS write is a checkpoint of the base and the commit's record;
 * an inline delta is the one {@link InlineDeltaCodec#computeDelta} sends for its commit. Only the
 * transaction ids, table UUIDs and times are pinned, so the bytes are the same on every run. Each
 * file must conform to catalog.proto and replay to the outcome its notes describe.
 *
 * <p>{@code TestFormatExplorer} fails when the fixtures embedded in index.html differ from these.
 * To regenerate them in place:
 *
 * <pre>
 *   mvn test -Dtest=FormatExplorerFixtures -Dexplorer.regenerate=true
 * </pre>
 *
 * <p>which also writes {@code target/format-explorer/fixtures.json}.
 */
public class FormatExplorerFixtures {

  static final Path HTML =
      Paths.get(System.getProperty("repo.root", ".."), "docs/format-explorer/index.html");
  private static final Path OUTPUT = Paths.get("target/format-explorer/fixtures.json");
  private static final Pattern FIXTURES =
      Pattern.compile("(<script id=\"fixtures-data\"[^>]*>)(.*?)(</script>)", Pattern.DOTALL);

  private static final UUID CATALOG_UUID = UUID.fromString("01900000-0000-7000-8000-000000000001");
  private static final long PINNED_TS = 1_746_518_400_000L; // 2025-05-06 08:00:00Z
  private static final Namespace WAREHOUSE = Namespace.of("warehouse");

  @Test
  @EnabledIfSystemProperty(named = "explorer.regenerate", matches = "true")
  void regenerate() throws IOException {
    String json = fixturesJson();
    Files.createDirectories(OUTPUT.getParent());
    Files.writeString(OUTPUT, json);
    String html = Files.readString(HTML);
    String spliced = splice(html, json);
    if (spliced.equals(html)) {
      System.out.println("The fixtures in " + HTML + " are current");
    } else {
      Files.writeString(HTML, spliced);
      System.out.println("Wrote " + json.length() + " bytes of fixtures to " + HTML);
    }
  }

  /**
   * The fixtures: catalog.proto's schema, the format versions the explorer checks, a deflate
   * probe and each scenario. Fails if a scenario does not conform to catalog.proto or does not
   * replay to its documented outcome.
   */
  static String fixturesJson() {
    List<Scenario> scenarios =
        List.of(
            emptyBootstrap(),
            lateBoundCreates(),
            createTableInline("create-table-inline-gzip", InlineMetadataCodecs.TAG_JSON_GZIP),
            createTableInline(
                "create-table-inline-structural", InlineMetadataCodecs.TAG_STRUCTURAL),
            updateTableInlineDelta(),
            evolveTableInlineDelta(),
            pointerMultiTableConflictRetry(),
            inlineMultiTableConflictRetry(),
            concurrentCreatesBoundAtReplay(),
            createByNameAfterADrop(),
            renameTableAcrossNamespaces(),
            viewsInlineAndPointer(),
            inlineManifestList(),
            compactionWithCommittedSetGc(),
            compactionPagesCommittedSet(),
            concurrentAppendsMerged(),
            concurrentAppendRefused(),
            new Day().scenario());
    for (Scenario scenario : scenarios) {
      String violation = CatalogProto.violation(scenario.bytes);
      if (violation != null) {
        throw new AssertionError(scenario.name + " does not conform to catalog.proto: " + violation);
      }
      try {
        scenario.check.accept(replay(scenario.bytes));
      } catch (RuntimeException | AssertionError e) {
        throw new AssertionError(scenario.name + " does not replay as its notes say", e);
      }
    }
    return emitJson(CatalogProto.schema(), scenarios);
  }

  /** The fixtures embedded in {@code html}, or null if it has no fixtures block. */
  static String embeddedFixtures(String html) {
    Matcher m = FIXTURES.matcher(html);
    return m.find() ? m.group(2) : null;
  }

  static String splice(String html, String json) {
    Matcher m = FIXTURES.matcher(html);
    if (!m.find()) {
      throw new IllegalStateException("index.html has no <script id=\"fixtures-data\"> block");
    }
    return html.substring(0, m.start(2)) + json + html.substring(m.end(2));
  }

  /**
   * The gzip codec's encoding of a fixed table metadata. Gzip output depends on the JDK's zlib
   * build, so {@code TestFormatExplorer} compares the fixtures only on a JDK that encodes this as
   * the fixtures' generator did.
   */
  static String deflateProbe() {
    return toHex(
        InlineMetadataCodecs.JSON_GZIP.encode(
            tableMetadata("019000ff-0000-7000-8000-000000000001", "s3://lake/probe", Map.of())));
  }

  // ============================================================
  // Scenarios
  // ============================================================

  /**
   * The file {@code FileIOCatalog.initialize} creates, a CAS write of an empty catalog with an
   * empty transaction, and the first create appended to it.
   */
  private static Scenario emptyBootstrap() {
    Log log = Log.cas(emptyCatalog(), txn(1), mut -> {},
        "Record 0: the empty transaction FileIOCatalog.initialize commits to create the file. "
            + "Its id joins the committed set, like any other.");
    log.append(txn(2), mut -> mut.createNamespace(Namespace.of("analytics")),
        "Record 1: CreateNamespace(id = -1, parent_id = 0, parent_removals = 0). "
            + "The id is late-bound: replay binds -1 to the checkpoint's next_namespace_id, 1, "
            + "and gives the namespace version 1. "
            + "parent_removals, the oneof's member a writer sends by default "
            + "(fileio.catalog.create.condition name), is the root's removals when the writer "
            + "read it, the names freed under it: the create applies if none was freed since "
            + "and no top-level namespace is named analytics. Replay bumps the root's version "
            + "to 1, so a concurrent top-level drop that read version 0 is rejected.");
    return log.scenario(
        "empty-bootstrap",
        "The smallest catalog: an 8-byte header, a checkpoint with only the catalog UUID, the "
            + "id counters and the root namespace row (id 0, empty name), and two records. Walk "
            + "every byte to learn the length framing and the Action oneof.",
        List.of(
            "The checkpoint's first field is min_reader_version (field 4): written first so an "
                + "old reader fails before decoding the rest.",
            "Every catalog holds the root as an ordinary Namespace row, id 0. It is not "
                + "addressable by name, but its version orders top-level creates and drops."),
        read -> {
          CatalogState state = read.state();
          expect(state.namespaceId(Namespace.of("analytics")), 1, "analytics id");
          expect(state.namespaceVersion(CatalogState.ROOT_ID), 1, "root version");
        });
  }

  /** A namespace and a table in it, created in one transaction. */
  private static Scenario lateBoundCreates() {
    Log log = Log.cas(emptyCatalog(), txn(10), mut -> {}, "Record 0: initialize.");
    TableIdentifier rawEvents = TableIdentifier.of(Namespace.of("staging"), "raw_events");
    log.append(txn(11),
        mut -> mut.createNamespace(Namespace.of("staging"))
            .createTable(rawEvents, "s3://lake/staging/raw_events/v1.metadata.json"),
        "Record 1: CreateNamespace(id = -1) and CreateTable(id = -1, namespace_id = -1, "
            + "namespace_removals = -1). The table names the namespace by its late-bound id; "
            + "replay binds the namespace first, then the table to it. A -1 means the namespace "
            + "is created in this transaction, so there is nothing of it to check.");
    return log.scenario(
        "txn-multi-action-with-late-bind",
        "Two actions in one transaction, a CreateNamespace and a CreateTable in it. Look for "
            + "the 5-byte varints of the negative ids.",
        List.of(
            "QUIRK: a negative int32 (a late-bound id, or a -1 version) is a 5-byte varint, not "
                + "the 10-byte sign extension proto3 specifies: ProtoCodec.writeRawVarint(int) "
                + "shifts a 32-bit int right unsigned. Readers generated by protoc accept it."),
        read -> {
          CatalogState state = read.state();
          expect(state.namespaceId(Namespace.of("staging")), 1, "staging id");
          expect(state.tableId(rawEvents), 1, "raw_events id");
        });
  }

  /** An inline table created with {@code codec}. */
  private static Scenario createTableInline(String name, byte codec) {
    boolean structural = codec == InlineMetadataCodecs.TAG_STRUCTURAL;
    String table = structural ? "products" : "orders";
    TableIdentifier ident = TableIdentifier.of(WAREHOUSE, table);
    Replica<CatalogState> base = warehouse(20 + codec);
    TableMetadata meta =
        tableMetadata(
            structural
                ? "019000cc-0000-7000-8000-000000000001"
                : "019000aa-0000-7000-8000-000000000001",
            "s3://lake/warehouse/" + table,
            Map.of("table-name", table));
    byte[] metadata = InlineMetadataCodecs.byTag(codec).encode(meta);
    Log log = Log.cas(base, txn(30 + codec), mut -> mut.createTableInline(ident, metadata, codec),
        "The CAS write that creates the table: a checkpoint of the catalog before it, then the "
            + "CreateTableInline record. Replay binds the table's id -1 to 1.");
    String description =
        structural
            ? "CreateTableInline carrying a TableMetadata in the structural codec "
                + "(metadata_codec = CODEC_STRUCTURAL, 1): gzip around a columnar layout, a "
                + "varint layout version, the JSON without snapshots and metadata log, then "
                + "snap_block and mdlog_block, both empty here. 'Show compact form' lists the "
                + "segments. At the corpus median the layout is 40% smaller than gzip(JSON) and "
                + "4-7x faster to decode lazily (docs/TM_ENCODING_BENCH_RESULTS.md)."
            : "CreateTableInline carrying a TableMetadata in the gzip codec (metadata_codec = "
                + "CODEC_JSON_GZIP, 0): Iceberg's gzip-compressed metadata JSON, format version "
                + "2, six columns, partitioned by day(ts). Expand 'Show recovered JSON'.";
    return log.scenario(name, description,
        List.of("The codec field is written even when it is 0: the decoder requires it."),
        List.of(structural ? structuralView(metadata, meta) : gzipView(metadata, meta)),
        read -> {
          CatalogState state = read.state();
          expect(state.tableId(ident), 1, table + " id");
          expect(state.inlineMetadataCodec(1), (int) codec, "codec");
        });
  }

  /** An append to an inline table, sent as a delta. */
  private static Scenario updateTableInlineDelta() {
    TableIdentifier events = TableIdentifier.of(WAREHOUSE, "events");
    TableMetadata meta =
        tableMetadata(
            "019000bb-0000-7000-8000-000000000001",
            "s3://lake/warehouse/events",
            Map.of("table-name", "events"));
    byte[] metadata = InlineMetadataCodecs.JSON_GZIP.encode(meta);
    Replica<CatalogState> base =
        Log.of(warehouse(40))
            .append(txn(41),
                mut -> mut.createTableInline(events, metadata, InlineMetadataCodecs.TAG_JSON_GZIP),
                null)
            .state();
    long snapshotId = 0x4f6c4a8e1234abcdL;
    byte[] delta =
        writerDelta(base, events,
            List.of(
                append(snapshotId, null, "events/metadata/snap-4f6c4a8e1234abcd-1-m0.avro", 0L),
                main(snapshotId)),
            PINNED_TS + 60_000L);
    Log log = Log.cas(base, txn(42), mut -> mut.updateTableInlineDelta(events, delta),
        "The append, as a TableMetadataDelta: an AddSnapshot (its summary a CompactSummary), "
            + "then a SetSnapshotRef moving main to it. The delta's last_updated_ms is the "
            + "committed one, and the snapshot's time is a delta from it; base_last_sequence_number "
            + "is the base's, which replay numbers the snapshot after.");
    return log.scenario(
        "update-table-inline-delta",
        "An UpdateTableInline whose payload is the delta InlineDeltaCodec.computeDelta sends for "
            + "an append to an inline table. Look for fixed64 (snapshot_id), a zigzag sint64 "
            + "(timestamp_delta_ms) and the deepest nesting in the format. The checkpoint's "
            + "InlineTable.metadata is the base metadata, gzip-encoded; click it to see the JSON.",
        List.of(),
        List.of(gzipView(metadata, meta)),
        read -> {
          CatalogState state = read.state();
          TableMetadata committed = inlineMetadata(state, events);
          expect(committed.currentSnapshot().snapshotId(), snapshotId, "current snapshot");
        });
  }

  /** A schema, partition spec, sort order and property change to an inline table, as a delta. */
  private static Scenario evolveTableInlineDelta() {
    TableIdentifier orders = TableIdentifier.of(WAREHOUSE, "orders");
    TableMetadata meta =
        tableMetadata(
            "019000ee-0000-7000-8000-000000000001",
            "s3://lake/warehouse/orders",
            Map.of("table-name", "orders", "commit.retry.num-retries", "4"));
    byte[] metadata = InlineMetadataCodecs.JSON_GZIP.encode(meta);
    Replica<CatalogState> base =
        Log.of(warehouse(45))
            .append(txn(46),
                mut -> mut.createTableInline(orders, metadata, InlineMetadataCodecs.TAG_JSON_GZIP),
                null)
            .state();
    Schema evolved =
        new Schema(
            org.apache.iceberg.relocated.com.google.common.collect.Lists.newArrayList(
                    Iterables.concat(
                        meta.schema().columns(),
                        List.of(Types.NestedField.optional(8, "region", Types.StringType.get()))))
                .stream()
                .collect(Collectors.toList()));
    Map<String, String> properties = new LinkedHashMap<>(meta.properties());
    properties.put("write.parquet.compression-codec", "lz4");
    properties.remove("commit.retry.num-retries");
    TableMetadata after =
        TableMetadata.buildFrom(replayBase(base.state(), orders))
            .setCurrentSchema(evolved, 8)
            .setDefaultPartitionSpec(
                PartitionSpec.builderFor(evolved).day("ts").identity("region").build())
            .setDefaultSortOrder(SortOrder.builderFor(evolved).asc("region").desc("ts").build())
            .setProperties(properties)
            .removeProperties(java.util.Set.of("commit.retry.num-retries"))
            .setLastUpdatedMillis(PINNED_TS + 60_000L)
            .discardChanges()
            .build();
    byte[] delta = writerDelta(base, orders, after);
    Log log = Log.cas(base, txn(47), mut -> mut.updateTableInlineDelta(orders, delta),
        "The change as a TableMetadataDelta: AddSchema with the new schema's JSON (gzip) and "
            + "SetCurrentSchema; AddPartitionSpec and SetDefaultPartitionSpec; AddSortOrder, "
            + "structured (no JSON), and SetDefaultSortOrder; and SetTableProperties with the "
            + "updated and removed keys. Replay ignores the schema, spec and order ids the "
            + "record carries and lets Iceberg's builder assign them, so a commit whose ids "
            + "replay would assign differently goes in full mode.");
    return log.scenario(
        "evolve-table-inline-delta",
        "An UpdateTableInline delta that evolves a table: adds a column, partitions by it, sorts "
            + "by it and changes two properties. Click AddSchema.schema_json for the schema; "
            + "SortField's enums decode to their names.",
        List.of(),
        List.of(gzipView(metadata, meta)),
        read -> {
          CatalogState state = read.state();
          TableMetadata committed = inlineMetadata(state, orders);
          expect(committed.schema().findField("region") != null, true, "region column");
          expect(committed.spec().fields().size(), 2, "partition fields");
          expect(committed.sortOrder().fields().size(), 2, "sort fields");
          expect(committed.properties().get("write.parquet.compression-codec"), "lz4", "codec");
          expect(committed.properties().containsKey("commit.retry.num-retries"), false,
              "removed property");
        });
  }

  /**
   * Two pointer tables, and three transactions: T1 updates A; T2, from the snapshot before T1,
   * updates A and B and is rejected as a whole; T3 retries it.
   */
  private static Scenario pointerMultiTableConflictRetry() {
    TableIdentifier a = TableIdentifier.of(WAREHOUSE, "A");
    TableIdentifier b = TableIdentifier.of(WAREHOUSE, "B");
    Replica<CatalogState> base =
        Log.of(warehouse(50))
            .append(txn(51), mut -> mut.createTable(a, "s3://lake/warehouse/A/v1.metadata.json")
                .createTable(b, "s3://lake/warehouse/B/v1.metadata.json"), null)
            .state();
    Log log = Log.checkpoint(base);
    log.append(txn(52), mut -> mut.updateTable(a, "s3://lake/warehouse/A/v2.metadata.json"),
        "T1: UpdateTableLocation(A, version = 1). Applies; A moves to version 2.");
    log.append(base, txn(53),
        mut -> mut.updateTable(a, "s3://lake/warehouse/A/v3.metadata.json")
            .updateTable(b, "s3://lake/warehouse/B/v2.metadata.json"),
        "T2, from the snapshot T1 did not see: UpdateTableLocation(A, version = 1) and "
            + "UpdateTableLocation(B, version = 1). Rejected: A is at version 2, and a "
            + "transaction applies all its actions or none, so B is not updated either. The "
            + "record stays in the log; replay skips it.");
    Replica<CatalogState> afterT1 = log.state(); // T2 was rejected
    log.append(afterT1, txn(54),
        mut -> mut.updateTable(a, "s3://lake/warehouse/A/v3.metadata.json")
            .updateTable(b, "s3://lake/warehouse/B/v2.metadata.json"),
        "T3: T2 retried on a fresh read, UpdateTableLocation(A, version = 2) and "
            + "UpdateTableLocation(B, version = 1). Applies.");
    return log.scenario(
        "pointer-multi-table-conflict-retry",
        "Two pointer tables A and B. Three appended transactions show version-based conflict "
            + "detection and atomic multi-table commits: T1 commits, T2 (both tables) is "
            + "rejected because A's version is stale, T3 (the retry) commits both.",
        List.of(),
        read -> {
          CatalogState state = read.state();
          expect(read.committed().contains(txn(52)), true, "T1 committed");
          expect(read.committed().contains(txn(53)), false, "T2 committed");
          expect(read.committed().contains(txn(54)), true, "T3 committed");
          expect(state.location(a), "s3://lake/warehouse/A/v3.metadata.json", "A");
          expect(state.location(b), "s3://lake/warehouse/B/v2.metadata.json", "B");
        });
  }

  /** The inline counterpart of {@link #pointerMultiTableConflictRetry}: each update a delta. */
  private static Scenario inlineMultiTableConflictRetry() {
    TableIdentifier a = TableIdentifier.of(WAREHOUSE, "A");
    TableIdentifier b = TableIdentifier.of(WAREHOUSE, "B");
    TableMetadata aMeta =
        tableMetadata("019000a1-0000-7000-8000-000000000001", "s3://lake/warehouse/A",
            Map.of("table-name", "A"));
    TableMetadata bMeta =
        tableMetadata("019000b1-0000-7000-8000-000000000001", "s3://lake/warehouse/B",
            Map.of("table-name", "B"));
    byte[] aBytes = InlineMetadataCodecs.JSON_GZIP.encode(aMeta);
    byte[] bBytes = InlineMetadataCodecs.JSON_GZIP.encode(bMeta);
    Replica<CatalogState> base =
        Log.of(warehouse(60))
            .append(txn(61),
                mut -> mut.createTableInline(a, aBytes, InlineMetadataCodecs.TAG_JSON_GZIP)
                    .createTableInline(b, bBytes, InlineMetadataCodecs.TAG_JSON_GZIP),
                null)
            .state();
    long s1 = 0x1111111111111111L;
    long s2a = 0x2222222222222222L;
    long s2b = 0x2222222222222223L;
    long s3a = 0x3333333333333333L;
    long s3b = 0x3333333333333334L;
    Log log = Log.checkpoint(base);
    byte[] t1 = writerDelta(base, a, appendToMain(s1, null, "A/metadata/snap-1.avro", 0L),
        PINNED_TS + 60_000L);
    log.append(txn(62), mut -> mut.updateTableInlineDelta(a, t1),
        "T1: UpdateTableInline(A, version = 1), a delta adding snapshot S1A and moving main to "
            + "it. Applies; A moves to version 2.");
    byte[] t2a = writerDelta(base, a, appendToMain(s2a, null, "A/metadata/snap-2.avro", 0L),
        PINNED_TS + 120_000L);
    byte[] t2b = writerDelta(base, b, appendToMain(s2b, null, "B/metadata/snap-2.avro", 0L),
        PINNED_TS + 120_000L);
    log.append(base, txn(63),
        mut -> mut.updateTableInlineDelta(a, t2a).updateTableInlineDelta(b, t2b),
        "T2, from the snapshot T1 did not see: UpdateTableInline(A, version = 1) and "
            + "UpdateTableInline(B, version = 1). Rejected as a whole: A is at version 2. B's "
            + "delta, valid on its own, never lands; this record is the only place its "
            + "snapshot appears, and the next CAS write drops it.");
    Replica<CatalogState> afterT1 = log.state(); // T2 was rejected
    byte[] t3a = writerDelta(afterT1, a, appendToMain(s3a, s1, "A/metadata/snap-3.avro", 0L),
        PINNED_TS + 180_000L);
    byte[] t3b = writerDelta(afterT1, b, appendToMain(s3b, null, "B/metadata/snap-3.avro", 0L),
        PINNED_TS + 180_000L);
    log.append(afterT1, txn(64),
        mut -> mut.updateTableInlineDelta(a, t3a).updateTableInlineDelta(b, t3b),
        "T3: the retry, UpdateTableInline(A, version = 2) with S3A on S1A, and "
            + "UpdateTableInline(B, version = 1). Applies.");
    return log.scenario(
        "inline-multi-table-conflict-retry",
        "The inline counterpart of pointer-multi-table-conflict-retry: each update is the delta "
            + "a writer sends for an append (AddSnapshot, SetSnapshotRef), in UpdateTableInline "
            + "(Action field 9) where the pointer scenario has UpdateTableLocation (field 7). In "
            + "pointer mode T2 names metadata files already written; here its delta is the only "
            + "copy of its snapshots. Click either InlineTable.metadata for the base JSON.",
        List.of(),
        List.of(gzipView(aBytes, aMeta), gzipView(bBytes, bMeta)),
        read -> {
          CatalogState state = read.state();
          expect(read.committed().contains(txn(63)), false, "T2 committed");
          TableMetadata aAfter = inlineMetadata(state, a);
          TableMetadata bAfter = inlineMetadata(state, b);
          expect(aAfter.currentSnapshot().snapshotId(), s3a, "A's current snapshot");
          expect(aAfter.currentSnapshot().parentId(), s1, "S3A's parent");
          expect(bAfter.currentSnapshot().snapshotId(), s3b, "B's current snapshot");
          expect(aAfter.snapshot(s2a) == null && bAfter.snapshot(s2b) == null, true,
              "T2's snapshots absent");
        });
  }

  /**
   * Four writers read one snapshot and each create a table. Replay binds their late-bound ids
   * in log order, so those that commit get different ids. Those that bind their names by name
   * commit beside each other; the one that binds it by the namespace's version, in the namespace
   * the first changed, is rejected.
   */
  private static Scenario concurrentCreatesBoundAtReplay() {
    Namespace sales = Namespace.of("sales");
    Namespace ops = Namespace.of("ops");
    Replica<CatalogState> base =
        Log.of(emptyCatalog())
            .append(txn(70), mut -> mut.createNamespace(sales).createNamespace(ops), null)
            .state();
    Log log = Log.checkpoint(base);
    log.append(base, txn(71),
        mut -> mut.createTable(TableIdentifier.of(sales, "orders"),
            "s3://lake/sales/orders/v1.metadata.json"),
        "W1: CreateTable(sales.orders, id = -1, namespace_removals = 0). Applies: sales has "
            + "freed no name and has no table named orders. Replay binds -1 to next_table_id, 1, "
            + "and bumps sales to version 2.");
    log.append(base, txn(72),
        mut -> mut.createTable(TableIdentifier.of(ops, "alerts"),
            "s3://lake/ops/alerts/v1.metadata.json"),
        "W2, from the same snapshot: CreateTable(ops.alerts, id = -1). Also -1, but replay binds "
            + "it to the next id now, 2. Before late binding both writers took id 1 from their "
            + "snapshot, and the second create overwrote the first (Bug 10).");
    log.append(base, txn(73),
        mut -> mut.createTable(TableIdentifier.of(sales, "refunds"),
            "s3://lake/sales/refunds/v1.metadata.json"),
        "W3, from the same snapshot: CreateTable(sales.refunds, namespace_removals = 0). "
            + "Applies, beside W1: no name in sales was freed since W3 read it, and refunds is "
            + "free. It gets id 3.");
    log.append(base, txn(74), CatalogMutation.CreateCondition.NAMESPACE,
        mut -> mut.createTable(TableIdentifier.of(sales, "archive"),
            "s3://lake/sales/archive/v1.metadata.json"),
        "W4, from the same snapshot, binding its name by the namespace's version "
            + "(fileio.catalog.create.condition namespace): CreateTable(sales.archive, "
            + "namespace_version = 1), the oneof's other member. Rejected: W1 moved sales to "
            + "version 2. Creates by namespace serialize on its version, and a create by name "
            + "bumps it too, so writers of both kinds can share a catalog.");
    return log.scenario(
        "concurrent-creates-bound-at-replay",
        "Four writers read the same snapshot and each append a create. The records carry the "
            + "same late-bound id; replay binds them to different ids in log order. A create by "
            + "name (CreateTable.namespace_removals) needs its name free and no name in its "
            + "namespace freed since its read; one by namespace (namespace_version) needs the "
            + "namespace unchanged.",
        List.of(),
        read -> {
          CatalogState state = read.state();
          expect(state.tableId(TableIdentifier.of(sales, "orders")), 1, "sales.orders id");
          expect(state.tableId(TableIdentifier.of(ops, "alerts")), 2, "ops.alerts id");
          expect(state.tableId(TableIdentifier.of(sales, "refunds")), 3, "sales.refunds id");
          expect(state.containsTable(TableIdentifier.of(sales, "archive")), false,
              "sales.archive exists");
        });
  }

  /**
   * A create by name whose record lands after its name was taken and freed again: the
   * namespace's removals moved, so it is rejected, though the name is free where it lands.
   */
  private static Scenario createByNameAfterADrop() {
    Namespace sales = Namespace.of("sales");
    TableIdentifier tmp = TableIdentifier.of(sales, "tmp");
    TableIdentifier orders = TableIdentifier.of(sales, "orders");
    Replica<CatalogState> base =
        Log.of(emptyCatalog())
            .append(txn(75), mut -> mut.createNamespace(sales)
                .createTable(tmp, "s3://lake/sales/tmp/v1.metadata.json"), null)
            .append(txn(76), mut -> mut.dropTable(tmp), null)
            .state();
    Log log = Log.checkpoint(base);
    log.append(base, txn(77),
        mut -> mut.createTable(orders, "s3://lake/sales/orders/v1.metadata.json"),
        "W2: CreateTable(sales.orders, namespace_removals = 1). Applies: one name freed in "
            + "sales (tmp's drop, in the checkpoint), as W2 read it, and orders free.");
    log.append(txn(78), mut -> mut.dropTable(orders),
        "W3: DropTable(sales.orders). Applies, and bumps sales' version and its removals to "
            + "2.");
    log.append(base, txn(79),
        mut -> mut.createTable(orders, "s3://lake/sales/orders/v1-w1.metadata.json"),
        "W1's create of sales.orders, staged on the checkpoint before W2's (namespace_removals "
            + "= 1), lands last: a copy of a record whose writer was told it failed, delayed in "
            + "flight on a log of blind appends. Rejected: sales' removals moved to 2, though "
            + "orders is free again. Had replay checked the name alone, W1's table would appear "
            + "after W1 was told the create failed; removals only grow, so a create by name "
            + "that failed fails on every later state (S2).");
    return log.scenario(
        "create-by-name-aba",
        "A namespace's removals (Namespace.removals, field 5 of the checkpoint's row: 1 here, "
            + "for the table dropped before it; absent while 0): each drop of a table or a child "
            + "namespace, and each rename out of a name, adds one. A create by name holds while "
            + "they are as its writer read them and its name is free.",
        List.of(),
        read -> {
          CatalogState state = read.state();
          expect(state.containsTable(orders), false, "sales.orders exists");
          expect(state.namespaceRemovals(state.namespaceId(sales)), 2, "sales removals");
        });
  }

  /** A rename into another namespace, and a stale update of the renamed table. */
  private static Scenario renameTableAcrossNamespaces() {
    Namespace staging = Namespace.of("staging");
    Namespace prod = Namespace.of("prod");
    TableIdentifier from = TableIdentifier.of(staging, "daily");
    TableIdentifier to = TableIdentifier.of(prod, "daily_v2");
    Replica<CatalogState> base =
        Log.of(emptyCatalog())
            .append(txn(80), mut -> mut.createNamespace(staging).createNamespace(prod)
                .createTable(from, "s3://lake/staging/daily/v1.metadata.json"), null)
            .state();
    Log log = Log.checkpoint(base);
    log.append(base, txn(81), mut -> mut.renameTable(from, to),
        "RenameTable(id = 1, version = 1, new_namespace_id = 2, new_namespace_removals = 0, "
            + "new_name = \"daily_v2\"). Applies: the new name binds as a create's (prod has "
            + "freed no name, and daily_v2 is free); the table keeps its id and metadata, moves "
            + "to version 2, both namespaces' versions are bumped, as a drop and a create would "
            + "bump them, and staging's removals, for the name it freed.");
    log.append(base, txn(82),
        mut -> mut.updateTable(from, "s3://lake/staging/daily/v2.metadata.json"),
        "An update from the snapshot before the rename: UpdateTableLocation(id = 1, version = "
            + "1). Rejected: the rename moved the table to version 2.");
    return log.scenario(
        "rename-table-across-namespaces",
        "A RenameTable (Action field 11) moving a table to another namespace, then a stale "
            + "writer's update of it. The table is addressed by id, so the update finds it, but "
            + "its version check fails.",
        List.of(),
        read -> {
          CatalogState state = read.state();
          expect(state.tableId(to), 1, "prod.daily_v2 id");
          expect(state.containsTable(from), false, "staging.daily exists");
          expect(state.location(to), "s3://lake/staging/daily/v1.metadata.json", "location");
        });
  }

  /**
   * A checkpoint holding a view, then a view (docs/VIEWS.md) created inline, a table create of
   * its name rejected, the view's replace by a pointer writer, and its rename.
   */
  private static Scenario viewsInlineAndPointer() {
    Namespace sales = Namespace.of("sales");
    TableIdentifier weekly = TableIdentifier.of(sales, "weekly_revenue");
    TableIdentifier view = TableIdentifier.of(sales, "daily_revenue");
    TableIdentifier renamed = TableIdentifier.of(sales, "revenue_by_day");
    Replica<CatalogState> base =
        Log.of(emptyCatalog())
            .append(txn(120), mut -> mut.createNamespace(sales)
                .createView(weekly, CatalogState.ViewMetadataRef.location(
                    "s3://lake/sales/weekly_revenue/metadata/00001-0c9e8a7b.gz.metadata.json")),
                null)
            .state();
    CatalogState.ViewMetadataRef inline = InlineViewMetadata.encode(viewMetadata(
        "SELECT day, sum(amount) AS revenue FROM sales.orders GROUP BY day"));
    Log log = Log.checkpoint(base);
    log.append(base, txn(121), mut -> mut.createView(view, inline),
        "CreateView (Action field 14; id = -1, namespace_removals = 0, name = "
            + "\"daily_revenue\"), its metadata inline: Iceberg's view JSON, gzipped "
            + "(inline_metadata, codec = CODEC_JSON_GZIP, the only codec a view takes). Views have "
            + "ids of their own: replay binds -1 to the checkpoint's next_view_id, 2. The name "
            + "binds as a table's would, and a table's name is one it may not take.");
    log.append(base, txn(122),
        mut -> mut.createTable(view, "s3://lake/sales/daily_revenue/v1.metadata.json"),
        "A writer that read the catalog before the view creates a table of its name: "
            + "CreateTable(namespace_removals = 0). Rejected: tables and views share a "
            + "namespace's names, and a view holds it.");
    Replica<CatalogState> withView = log.state();
    log.append(withView, txn(123),
        mut -> mut.updateView(view, CatalogState.ViewMetadataRef.location(
            "s3://lake/sales/daily_revenue/metadata/00002-4f1d2c3b.gz.metadata.json")),
        "UpdateView (Action field 15; id = 2, version = 1): a pointer writer's replace sends "
            + "the view's whole next metadata as a file's location. A view carries its whole "
            + "metadata on every commit but a change of an inline view's properties alone, so "
            + "it changes form here: inline to pointer, which sets its identity_version. It "
            + "applies only on the version read, under any conflict encoding.");
    log.append(txn(124), mut -> mut.renameView(view, renamed),
        "RenameView (Action field 17; id = 2, version = 2, new_namespace_removals = 0): the "
            + "new name binds as a create's, across tables and views; the view keeps its id and "
            + "metadata, and sales counts the name it freed.");
    return log.scenario(
        "views-inline-and-pointer",
        "Views (docs/VIEWS.md): a checkpoint holding a pointer view, then a view's life as "
            + "records: CreateView inline, a table create of its name rejected, an UpdateView "
            + "that moves it to a metadata file, and a RenameView. Click CreateView's "
            + "inline_metadata for its JSON.",
        List.of(
            "The checkpoint holds weekly_revenue as a View row (Checkpoint.views, field 14), "
                + "with next_view_id (field 7), and says min_reader_version 2, as every "
                + "checkpoint holding a view does: a reader before views would drop it.",
            "Views are their own kind under a namespace, with their own ids, sharing the "
                + "namespace's names with its tables."),
        read -> {
          CatalogState state = read.state();
          expect(state.containsView(view), false, "sales.daily_revenue exists");
          expect(state.viewId(renamed), 2, "sales.revenue_by_day id");
          expect(state.viewVersion(2), 3, "view version");
          expect(state.containsTable(view), false, "the rejected table exists");
          expect(state.viewEntry(renamed).metadataLocation,
              "s3://lake/sales/daily_revenue/metadata/00002-4f1d2c3b.gz.metadata.json",
              "location");
          expect(state.viewId(weekly), 1, "sales.weekly_revenue id");
        });
  }

  /** A view's metadata, pinned: one version of {@code sql} over two columns. */
  private static org.apache.iceberg.view.ViewMetadata viewMetadata(String sql) {
    Schema schema = new Schema(
        Types.NestedField.optional(1, "day", Types.DateType.get()),
        Types.NestedField.optional(2, "revenue", Types.DecimalType.of(18, 2)));
    return org.apache.iceberg.view.ViewMetadata.builder()
        .assignUUID("019000ee-0000-7000-8000-000000000001")
        .setLocation("s3://lake/sales/daily_revenue")
        .setCurrentVersion(
            org.apache.iceberg.view.ImmutableViewVersion.builder()
                .versionId(1)
                .schemaId(schema.schemaId())
                .timestampMillis(PINNED_TS)
                .defaultNamespace(Namespace.of("sales"))
                .putSummary("engine-name", "spark")
                .addRepresentations(org.apache.iceberg.view.ImmutableSQLViewRepresentation.builder()
                    .dialect("spark").sql(sql).build())
                .build(),
            schema)
        .build();
  }

  /**
   * An inline-ML table: its snapshots' manifest lists live in the catalog, as a manifest pool
   * and each snapshot's indices into it.
   */
  private static Scenario inlineManifestList() {
    TableIdentifier clicks = TableIdentifier.of(WAREHOUSE, "clicks");
    TableMetadata meta =
        tableMetadata("019000dd-0000-7000-8000-000000000001", "s3://lake/warehouse/clicks",
            Map.of("table-name", "clicks"));
    byte[] metadata = InlineMetadataCodecs.JSON_GZIP.encode(meta);
    // The table's manifest prefix, which replay gives it from its metadata: the manifests its
    // writers name under it (SnapshotProducer: <commit UUID>-m<N>.avro) are their UUID and N
    String prefix = "s3://lake/warehouse/clicks/metadata/";
    long s1 = 0x5151515151515151L;
    long s2 = 0x5252525252525252L;
    ManifestFile m1 = manifest(prefix + "9d1c2e3f-4a5b-4c6d-8e7f-0a1b2c3d4e5f-m0.avro", s1, 1, 20_200);
    ManifestFile m2 = manifest(prefix + "9d1c2e3f-4a5b-4c6d-8e7f-0a1b2c3d4e5f-m1.avro", s1, 1, 20_201);
    ManifestFile m3 = manifest(prefix + "1f2e3d4c-5b6a-4978-8a6b-5c4d3e2f1a0b-m0.avro", s2, 2, 20_200);
    // Inline-ML deltas are built by hand: the writer's manifest updates come from the
    // InlineSnapshot its producer returned, which only FileIOCatalog holds.
    byte[] first =
        InlineDeltaCodec.encodeDelta(
            List.of(
                withFootprint(withEngine(append(s1, null, "", 0L)), "append", Footprint.BLIND),
                main(s1),
                new InlineDeltaCodec.AddManifestUpdate(s1, m1, prefix, 0),
                new InlineDeltaCodec.AddManifestUpdate(s1, m2, prefix, 1)),
            PINNED_TS + 60_000L,
            meta);
    Replica<CatalogState> afterFirst =
        Log.of(warehouse(90))
            .append(txn(91),
                mut -> mut.createTableInline(clicks, metadata, InlineMetadataCodecs.TAG_JSON_GZIP),
                null)
            .append(txn(92), mut -> mut.updateTableInlineDelta(clicks, first), null)
            .state();
    TableMetadata base = inlineMetadata(afterFirst.state(), clicks);
    byte[] second =
        InlineDeltaCodec.encodeDelta(
            List.of(
                withFootprint(
                    withEngine(append(s2, s1, "", 0L)), "replace", compactionOfDay(20_200)),
                main(s2),
                new InlineDeltaCodec.RemoveManifestUpdate(s2, new int[] {0}),
                new InlineDeltaCodec.AddManifestUpdate(s2, m3, prefix, 0)),
            PINNED_TS + 120_000L,
            base);
    Log log = Log.cas(afterFirst, txn(93), mut -> mut.updateTableInlineDelta(clicks, second),
        "A CAS write. The checkpoint's InlineTable holds its manifest prefix (the metadata "
            + "directory of its location, which replay gave it at the create), the pool [m1, m2] "
            + "as their commit's UUID (16 bytes) and number under it, and S1's indices [0, 1]. "
            + "The record's delta adds S2 on S1 with an "
            + "empty manifest_list (its list is inline), removes m1 by its index in S1's list "
            + "(parent_indices [0]) and inserts m3 at position 0: replay builds S2's list from "
            + "its parent's, less the removed, with the added at their positions, [m3, m2]. "
            + "S2's summary keeps S1's extra entries (inherits_parent_extra: iceberg-version "
            + "and the engine's, the same in every snapshot a writer makes) and states its "
            + "counts but the totals and manifest counts, which replay derives from S1's summary "
            + "and S2's list. S2's id is written once, in AddSnapshot: the ref, the removal and the "
            + "manifest it wrote leave it out, as the delta's only new snapshot's. m3 is named "
            + "under the prefix, whose CRC-32 the delta states (manifest_prefix_digest). Each "
            + "new snapshot carries its producer's footprint: S1's BLIND (an "
            + "append), S2's VALIDATED (a compaction of day 20200, m1's files into m3's, whose "
            + "retry would check that no delete files were added in that day: one "
            + "FootprintCheck, NO_DELETES_ADDED, over a PartitionScope of one PartitionTuple, "
            + "the day as a 4-byte little-endian int). A record that names S1's list or "
            + "summary does not apply where S1 is gone.");
    return log.scenario(
        "inline-manifest-list",
        "An inline-ML table (fileio.catalog.inline.manifests): no manifest list files. The "
            + "checkpoint carries each table's manifest_pool and per-snapshot snapshot_refs; a "
            + "delta changes a snapshot's list with AddManifestDelta and RemoveManifestDelta, "
            + "naming what the state holds by reference: manifests by name under the table's "
            + "prefix, removals by index in the parent's list, summary entries by the parent's.",
        List.of(
            "snapshot_refs name manifests by ordinal (pool_ordinals, assigned when a manifest "
                + "is first pooled); a list is whole (ordinals) or a change of its parent's: base, "
                + "the entry that many before it, less removed positions, with added "
                + "(position, ordinal) pairs. RemoveManifestDelta.parent_indices is packed."),
        List.of(gzipView(metadata, meta)),
        read -> {
          CatalogState state = read.state();
          int id = state.tableId(clicks);
          expect(state.manifestListPrefix(id), prefix, "the manifest prefix");
          expect(paths(state.inlineManifests(id, s1)), List.of(m1.path(), m2.path()), "S1's list");
          expect(paths(state.inlineManifests(id, s2)), List.of(m3.path(), m2.path()), "S2's list");
          expect(inlineMetadata(state, clicks).snapshot(s2).summary().get("iceberg-version"),
              ICEBERG_VERSION, "S2's iceberg-version, kept from S1's summary");
        });
  }

  // A build of Iceberg, fixed: a summary's bytes do not move with the build that made them
  static final String ICEBERG_VERSION =
      "Apache Iceberg 1.12.0 (commit 4d7c2f1e9a8b6c5d3e2f1a0b9c8d7e6f5a4b3c2d)";

  /** {@code add} with the entries Iceberg and a Spark job put in every snapshot's summary. */
  private static InlineDeltaCodec.AddSnapshotUpdate withEngine(
      InlineDeltaCodec.AddSnapshotUpdate add) {
    Map<String, String> summary = new LinkedHashMap<>(add.summary);
    summary.put("iceberg-version", ICEBERG_VERSION);
    summary.put("engine-name", "spark");
    summary.put("engine-version", "3.5.4");
    summary.put("app-id", "local-1761300000000");
    summary.put("changed-partition-count", "1");
    return with(add, summary, add.footprint);
  }

  /**
   * Two writers append to one version of a table under manifest-window: the second record lands
   * on the table the first changed, and replay merges it there.
   */
  private static Scenario concurrentAppendsMerged() {
    Race race = new Race(100);
    byte[] second = race.append(race.s2b, race.afterS1, race.m3);
    race.log.append(race.afterS1, txn(106), mut -> mut.updateTableInlineDelta(race.clicks, second),
        "Writer B's append, from the same version as A's: S2B on S1, adding m3, as B read the "
            + "table (sequence number 2, total-data-files 2, manifests-kept 1, which its record "
            + "leaves to replay, as on that version they follow from S1's). It lands on the "
            + "version A's record made. Under manifest-window an append that validates nothing "
            + "(its footprint, BLIND) and finds its branch not reset and nothing it builds on "
            + "removed merges: replay finalizes it as Iceberg's retry would commit it, S2B's "
            + "parent S2A, its sequence number and m3's 3, its list built on S2A's, [m3, m2, m1], "
            + "and its totals and manifest counts counted there, total-data-files 3, "
            + "manifests-kept 2. Nothing is retried or rewritten: the record is the same bytes "
            + "whichever version it lands on.");
    return race.log.scenario(
        "concurrent-appends-merged",
        "Two writers append to one version of an inline-ML table in a catalog whose first "
            + "record fixes its conflict encoding (SetConflictEncoding, manifest-window). Both "
            + "commit, with no retry: the second record is merged where it lands. Under "
            + "lamport it would be rejected for the version it read, and its writer would read "
            + "again and resend.",
        List.of(),
        List.of(),
        read -> {
          TableMetadata table = inlineMetadata(read.state(), race.clicks);
          expect(table.currentSnapshot().snapshotId(), race.s2b, "the head");
          expect(table.snapshot(race.s2b).parentId(), race.s2a, "S2B's parent");
          expect(table.snapshot(race.s2b).sequenceNumber(), 3L, "S2B's sequence number");
          expect(table.snapshot(race.s2b).summary().get("total-data-files"), "3",
              "S2B's total-data-files");
          expect(table.snapshot(race.s2b).summary().get("manifests-kept"), "2",
              "S2B's manifests-kept");
          expect(paths(read.state().inlineManifests(read.state().tableId(race.clicks), race.s2b)),
              List.of(race.m3.path(), race.m2.path(), race.m1.path()), "S2B's list");
        });
  }

  /**
   * The race of {@link #concurrentAppendsMerged}, with an expiry of S1 landing first: the second
   * record does not apply, and its writer's retry does.
   */
  private static Scenario concurrentAppendRefused() {
    Race race = new Race(110);
    TableMetadata afterA = inlineMetadata(race.log.state().state(), race.clicks);
    byte[] expiry =
        InlineDeltaCodec.encodeDelta(
            List.of(new InlineDeltaCodec.RemoveSnapshotsUpdate(List.of(race.s1))),
            PINNED_TS + 300_000L, afterA);
    race.log.append(txn(116), mut -> mut.updateTableInlineDelta(race.clicks, expiry),
        "An expiry of S1, which only S2A's ancestry names: RemoveSnapshots drops S1 and its "
            + "list; the pool keeps m1, which S2A's list holds.");
    byte[] second = race.append(race.s2b, race.afterS1, race.m3);
    race.log.append(race.afterS1, txn(117), mut -> mut.updateTableInlineDelta(race.clicks, second),
        "Writer B's append, as in concurrent-appends-merged, from the version before A's append "
            + "and the expiry. It does not apply, and stays in the log until a CAS write drops "
            + "it. Manifest-window reads a snapshot removed since its base as a guard (the "
            + "window and the lists it reads may be gone), and the record names what only S1 "
            + "holds: its summary's extra entries (inherits_parent_extra) and, in a commit that "
            + "removed manifests, S1's list by index. A record that names its parent by "
            + "reference applies only where the parent is (Landing.unresolved).");
    Replica<CatalogState> afterExpiry = race.log.state();
    long s3b = race.s2b + 1;
    byte[] retry = race.append(s3b, afterExpiry, race.m3, race.s2a, 3);
    race.log.append(afterExpiry, txn(118),
        mut -> mut.updateTableInlineDelta(race.clicks, retry),
        "B's retry, from the version after the expiry: S3B on S2A, with m3 again. Applies.");
    return race.log.scenario(
        "concurrent-append-refused",
        "The race of concurrent-appends-merged, with an expiry of the snapshot both writers read "
            + "landing between them: the second writer's record names that snapshot by "
            + "reference, so it is refused where the snapshot is gone, and the writer's retry "
            + "commits on the table as it is.",
        List.of(),
        List.of(),
        read -> {
          TableMetadata table = inlineMetadata(read.state(), race.clicks);
          expect(read.committed().contains(txn(117)), false, "B's first record committed");
          expect(table.snapshot(race.s1) == null, true, "S1 expired");
          expect(table.snapshot(race.s2b) == null, true, "S2B absent");
          expect(table.currentSnapshot().snapshotId(), s3b, "the head");
          expect(table.snapshot(s3b).parentId(), race.s2a, "S3B's parent");
        });
  }

  /**
   * An inline-ML table in a manifest-window catalog, S1 an append of m1, and writer A's append
   * of m2 (S2A) from the version after S1, which a second writer read too.
   */
  private static final class Race {
    final TableIdentifier clicks = TableIdentifier.of(WAREHOUSE, "clicks");
    final String prefix = "s3://lake/warehouse/clicks/metadata/";
    final long s1;
    final long s2a;
    final long s2b;
    final ManifestFile m1;
    final ManifestFile m2;
    final ManifestFile m3;
    final Log log;
    final Replica<CatalogState> afterS1;

    Race(int seq) {
      s1 = 0x6161616161616161L + seq;
      s2a = 0x6262626262626262L + seq;
      s2b = 0x6363636363636363L + seq;
      m1 = manifest(prefix + "0a0b0c0d-1e2f-4a3b-8c4d-5e6f7a8b9c0d-m0.avro", s1, 1, 20_200);
      m2 = manifest(prefix + "1a1b1c1d-2e3f-4b4c-9d5e-6f7a8b9c0d1e-m0.avro", s2a, 2, 20_201);
      m3 = manifest(prefix + "2a2b2c2d-3e4f-4c5d-ae6f-7a8b9c0d1e2f-m0.avro", s2b, 2, 20_202);
      TableMetadata meta =
          tableMetadata("019000de-0000-7000-8000-000000000001", "s3://lake/warehouse/clicks",
              Map.of("table-name", "clicks"));
      byte[] metadata = InlineMetadataCodecs.JSON_GZIP.encode(meta);
      log = Log.of(emptyCatalog());
      log.appendRecord(
          ProtoCodec.encodeTransaction(new ProtoCodec.Transaction(txn(seq),
              List.of(new ProtoCodec.SetConflictEncodingAction("manifest-window")))),
          "SetConflictEncoding: the catalog's first record fixes how replay judges a table update "
              + "on a version other than the one its writer read, and how it buckets refs and "
              + "partitions: Iceberg's bucket hash (MURMUR3_X86_32), 16 ref buckets, and no "
              + "partition buckets, which manifest-window does not keep. manifest-window merges "
              + "one where Iceberg's retry would commit it the same.");
      log.append(txn(seq + 1), mut -> mut.createNamespace(WAREHOUSE), null);
      log.append(txn(seq + 2),
          mut -> mut.createTableInline(clicks, metadata, InlineMetadataCodecs.TAG_JSON_GZIP), null);
      byte[] first = append(s1, log.state(), m1, null, 1);
      log.append(txn(seq + 3), mut -> mut.updateTableInlineDelta(clicks, first),
          "S1, an append of m1.");
      afterS1 = log.state();
      byte[] a = append(s2a, afterS1, m2);
      log.append(afterS1, txn(seq + 5), mut -> mut.updateTableInlineDelta(clicks, a),
          "Writer A's append: S2A on S1, adding m2 at the head of the list. Applies on the "
              + "version it read.");
    }

    /** A fast append of {@code manifest} on S1, as a writer that read {@code read} sends it. */
    byte[] append(long snapshotId, Replica<CatalogState> read, ManifestFile manifest) {
      return append(snapshotId, read, manifest, s1, 2);
    }

    /** A fast append of {@code manifest} on {@code parent}, {@code total} data files after it. */
    byte[] append(long snapshotId, Replica<CatalogState> read, ManifestFile manifest, Long parent,
        int total) {
      TableMetadata base = inlineMetadata(read.state(), clicks);
      // The summary FastAppend makes: its totals its parent's with what it adds, its list its
      // parent's with the manifest it wrote. Its record leaves both to replay.
      Map<String, String> summary = new LinkedHashMap<>();
      summary.put("operation", "append");
      summary.put("added-data-files", "1");
      summary.put("added-records", "1024");
      summary.put("total-data-files", String.valueOf(total));
      summary.put("total-records", String.valueOf(1024 * total));
      summary.put("total-files-size", "0");
      summary.put("total-delete-files", "0");
      summary.put("total-position-deletes", "0");
      summary.put("total-equality-deletes", "0");
      summary.put("manifests-created", "1");
      summary.put("manifests-kept", String.valueOf(total - 1));
      summary.put("manifests-replaced", "0");
      InlineDeltaCodec.AddSnapshotUpdate add =
          new InlineDeltaCodec.AddSnapshotUpdate(
              snapshotId, "", summary, 0L, null, null, parent, null, null, Footprint.BLIND);
      ManifestFile written = manifestFile(manifest, snapshotId, base.lastSequenceNumber() + 1);
      return InlineDeltaCodec.encodeDelta(
          List.of(withEngine(add), main(snapshotId),
              new InlineDeltaCodec.AddManifestUpdate(snapshotId, written, prefix, 0)),
          base.lastUpdatedMillis() + 60_000L, base, listSizes(read, clicks));
    }
  }

  /** {@code manifest} as {@code snapshotId} writes it, numbered {@code sequenceNumber}. */
  private static ManifestFile manifestFile(
      ManifestFile manifest, long snapshotId, long sequenceNumber) {
    return new ProtoCodec.DecodedManifestFile(
        manifest.path(), manifest.length(), manifest.partitionSpecId(), manifest.content().id(),
        sequenceNumber, sequenceNumber, snapshotId, 1, 0, 0, 1_024L, 0L, 0L,
        manifest.partitions(), null, null);
  }

  /**
   * A table after a day of commits, against the files Iceberg writes for the same history. One
   * inline-ML table in the structural codec, a commit every 14.4 minutes: Spark's appends of one
   * file each, which merge the table's manifests into one once there are {@code
   * commit.manifest.min-count-to-merge} of them (the table sets 10), an expiry after the 90th
   * keeping the newest 50 snapshots, and a CAS write at the 91st, after which the day's last nine
   * commits append. Beside the catalog it keeps the table as Iceberg's files hold it, and measures
   * them: a metadata.json per commit (uncompressed, Iceberg's default) and a manifest list per
   * snapshot ({@link ManifestListFiles}: Iceberg's writer).
   */
  private static final class Day {
    static final int COMMITS = 100;
    static final int EXPIRE_AFTER = 90;
    static final int KEEP = 50;
    static final int MIN_COUNT_TO_MERGE = 10;
    static final long EVERY_MS = 864_000L;
    static final long RETENTION_MS = 1_800_000L;
    static final int TODAY = 20_214; // 2025-05-06, days from the epoch
    final TableIdentifier events = TableIdentifier.of(WAREHOUSE, "events");
    final String prefix = "s3://lake/warehouse/events/metadata/";
    final Random random = new Random(15);
    final List<Long> snapshots = new ArrayList<>();
    final Map<Long, Integer> listBytes = new LinkedHashMap<>();
    List<ManifestFile> list = List.of();
    long totalRecords;
    long totalSize;
    Log log;
    Replica<CatalogState> state;
    // The table as Iceberg's files hold it, and what they cost
    TableMetadata iceberg;
    int metadataFiles;
    long metadataBytes;
    long metadataGzipBytes;
    int lastMetadataBytes;
    // What the catalog wrote
    long recordBytes;
    long appendBytes;
    int appends;
    long mergeBytes;
    int merges;
    int expiryBytes;
    int checkpointBytes;
    int gcBytes;
    Replica<CatalogState> atCas;

    Day() {
      Map<String, String> props = new LinkedHashMap<>();
      props.put("table-name", "events");
      props.put("commit.manifest.min-count-to-merge", String.valueOf(MIN_COUNT_TO_MERGE));
      TableMetadata meta =
          tableMetadata("019000df-0000-7000-8000-000000000001", "s3://lake/warehouse/events",
              props);
      byte codec = InlineMetadataCodecs.TAG_STRUCTURAL;
      byte[] metadata = InlineMetadataCodecs.byTag(codec).encode(meta);
      log = Log.cas(warehouse(150), txnAt(at(0), 0),
          mut -> mut.createTableInline(events, metadata, codec), null);
      state = log.state();
      iceberg = TableMetadataParser.fromJson(metadataFile(0), TableMetadataParser.toJson(meta));
      for (int i = 1; i <= EXPIRE_AFTER; i++) {
        commit(i, null);
      }
      expire();
      atCas = state;
      log = Log.checkpoint(atCas);
      checkpointBytes = log.file.length;
      log.gc(at(EXPIRE_AFTER + 1) - RETENTION_MS,
          "GC: the CAS write drops the committed ids older than the retention (30 minutes), all "
              + "but the last two commits' and the expiry's. The checkpoint before it holds every "
              + "id of the day: a GC is a record, which replay applies.");
      gcBytes = log.file.length - checkpointBytes;
      commit(EXPIRE_AFTER + 1,
          "The 91st commit, the first after the CAS write, is a merge append: its list is one "
              + "manifest. RemoveManifestDelta names the nine manifests of its parent's list by "
              + "index (parent_indices 0-8), and AddManifestDelta adds the merged manifest, "
              + "<commit UUID>-m1.avro, as its UUID and number under the table's prefix. The "
              + "summary keeps the parent's engine entries (inherits_parent_extra) and states "
              + "its counts. The snapshot's id is written once, and its parent's.");
      commit(EXPIRE_AFTER + 2,
          "A fast append: the new manifest at the head of the list (position 0), m0 of its "
              + "commit's UUID.");
      for (int i = EXPIRE_AFTER + 3; i < COMMITS; i++) {
        commit(i, null);
      }
      commit(COMMITS,
          "The day's last commit merges again: one manifest of the table's 100 files "
              + "(existing_files_count 99), its min_sequence_number the oldest file's.");
    }

    /** When commit {@code i} lands: the day starts an hour after the fixtures' epoch. */
    static long at(int i) {
      return PINNED_TS + 3_600_000L + i * EVERY_MS;
    }

    /** The id of the record at {@code ms}, its random bits seeded by {@code seed}. */
    static UUID txnAt(long ms, int seed) {
      return UuidV7.newUuidV7(ms, new Random(1500 + seed));
    }

    /** Commit {@code i}: an append of one file, merging the table's manifests if there are enough. */
    void commit(int i, String note) {
      TableMetadata base = inlineMetadata(state.state(), events);
      long snapshotId = random.nextLong() & Long.MAX_VALUE;
      UUID commit = uuidV4(random);
      long sequenceNumber = base.lastSequenceNumber() + 1;
      long rows = 40_000 + random.nextInt(80_000);
      long size = rows * 37 + random.nextInt(4_096);
      totalRecords += rows;
      totalSize += size;
      Map<String, String> summary = new LinkedHashMap<>();
      summary.put("operation", "append");
      summary.put("added-data-files", "1");
      summary.put("added-records", String.valueOf(rows));
      summary.put("added-files-size", String.valueOf(size));
      summary.put("total-records", String.valueOf(totalRecords));
      summary.put("total-files-size", String.valueOf(totalSize));
      summary.put("total-data-files", String.valueOf(i));
      summary.put("total-delete-files", "0");
      summary.put("total-position-deletes", "0");
      summary.put("total-equality-deletes", "0");
      boolean folds = list.size() + 1 >= MIN_COUNT_TO_MERGE;
      // MergeAppend's: the manifest it wrote, and the table's it kept or folded into it
      summary.put("manifests-created", "1");
      summary.put("manifests-kept", String.valueOf(folds ? 0 : list.size()));
      summary.put("manifests-replaced", String.valueOf(folds ? list.size() : 0));
      Long parent = base.currentSnapshot() == null ? null : base.currentSnapshot().snapshotId();
      List<InlineDeltaCodec.DeltaUpdate> updates = new ArrayList<>();
      updates.add(withEngine(new InlineDeltaCodec.AddSnapshotUpdate(
          snapshotId, "", summary, 0L, null, null, parent, null, null, Footprint.BLIND)));
      updates.add(main(snapshotId));
      // MergeAppend writes the new file's manifest (-m0), then merges the table's manifests with
      // it into one (-m1) once there are enough
      ManifestFile written = dataManifest(prefix + commit + "-m0.avro", snapshotId,
          sequenceNumber, sequenceNumber, 1, rows, 0L);
      boolean merge = list.size() + 1 >= MIN_COUNT_TO_MERGE;
      if (merge) {
        updates.add(new InlineDeltaCodec.RemoveManifestUpdate(
            snapshotId, IntStream.range(0, list.size()).toArray()));
        long oldest = list.stream().mapToLong(ManifestFile::minSequenceNumber).min().orElseThrow();
        written = dataManifest(prefix + commit + "-m1.avro", snapshotId, sequenceNumber, oldest,
            i, rows, totalRecords - rows);
        list = List.of(written);
      } else {
        List<ManifestFile> next = new ArrayList<>();
        next.add(written);
        next.addAll(list);
        list = next;
      }
      updates.add(new InlineDeltaCodec.AddManifestUpdate(snapshotId, written, prefix, 0));
      byte[] delta = InlineDeltaCodec.encodeDelta(updates, at(i), base, listSizes(state, events));
      int before = log.file.length;
      log.append(state, txnAt(at(i), i), mut -> mut.updateTableInlineDelta(events, delta), note);
      int bytes = log.file.length - before;
      recordBytes += bytes;
      if (merge) {
        mergeBytes += bytes;
        merges++;
      } else {
        appendBytes += bytes;
        appends++;
      }
      state = log.state();
      snapshots.add(snapshotId);

      // Iceberg's files for the same commit: the snapshot's manifest list, and a metadata.json
      CatalogState catalog = state.state();
      Snapshot snapshot = inlineMetadata(catalog, events).snapshot(snapshotId);
      InMemoryOutputFile file =
          new InMemoryOutputFile(prefix + "snap-" + snapshotId + "-1-" + commit + ".avro");
      Snapshot listed = ManifestListFiles.write(
          2, snapshot, catalog.inlineManifests(catalog.tableId(events), snapshotId), file);
      listBytes.put(snapshotId, file.toByteArray().length);
      writeMetadata(TableMetadata.buildFrom(iceberg)
          .addSnapshot(listed)
          .setLastUpdatedMillis(at(i))
          .setBranchSnapshot(snapshotId, SnapshotRef.MAIN_BRANCH)
          .build());
    }

    /** The expiry after commit {@link #EXPIRE_AFTER}: all but the newest {@link #KEEP}. */
    void expire() {
      TableMetadata base = inlineMetadata(state.state(), events);
      List<Long> expired = new ArrayList<>(snapshots.subList(0, snapshots.size() - KEEP));
      long ms = at(EXPIRE_AFTER) + 300_000L;
      byte[] delta = InlineDeltaCodec.encodeDelta(
          List.of(new InlineDeltaCodec.RemoveSnapshotsUpdate(expired)), ms, base);
      int before = log.file.length;
      log.append(state, txnAt(ms, 1_000), mut -> mut.updateTableInlineDelta(events, delta), null);
      expiryBytes = log.file.length - before;
      recordBytes += expiryBytes;
      state = log.state();
      writeMetadata(TableMetadata.buildFrom(iceberg)
          .removeSnapshots(expired)
          .setLastUpdatedMillis(ms)
          .build());
    }

    /** Writes {@code next} as Iceberg does, and reads it back as Iceberg's next commit does. */
    void writeMetadata(TableMetadata next) {
      byte[] json = TableMetadataParser.toJson(next).getBytes(StandardCharsets.UTF_8);
      metadataFiles++;
      metadataBytes += json.length;
      metadataGzipBytes += gzipped(json);
      lastMetadataBytes = json.length;
      iceberg = TableMetadataParser.fromJson(
          metadataFile(metadataFiles), new String(json, StandardCharsets.UTF_8));
    }

    /** The location of the table's {@code version}th metadata file, named as Iceberg names it. */
    String metadataFile(int version) {
      return prefix + String.format("%05d-%s.metadata.json", version, uuidV4(random));
    }

    /** A data manifest of {@code files} files in today's partition. */
    static ManifestFile dataManifest(String path, long snapshotId, long sequenceNumber,
        long minSequenceNumber, int files, long addedRows, long existingRows) {
      ByteBuffer bound =
          ByteBuffer.allocate(4).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(0, TODAY);
      return new ProtoCodec.DecodedManifestFile(
          path, 6_100L + 420L * (files - 1), 0, 0, sequenceNumber, minSequenceNumber,
          snapshotId, 1, files - 1, 0, addedRows, existingRows, 0L,
          List.of(new GenericPartitionFieldSummary(false, false, bound, bound)), null, null);
    }

    Scenario scenario() {
      CatalogState end = log.state().state();
      int id = end.tableId(events);
      TableMetadata table = inlineMetadata(end, events);
      long retainedLists = table.snapshots().stream()
          .mapToLong(s -> listBytes.get(s.snapshotId())).sum();
      long allLists = listBytes.values().stream().mapToLong(Integer::longValue).sum();
      long head = table.currentSnapshot().snapshotId();
      long catalogWrote = recordBytes + checkpointBytes + gcBytes;
      long icebergWrote = metadataBytes + allLists;
      int pool = atCas.state().manifestPool(atCas.state().tableId(events)).size();
      String history = String.format(
          "The day as records: %d commits in %,d B (each with its length): a fast append %,d B "
              + "on average, a merge %,d B, naming the manifests it replaces by index in its "
              + "parent's list; the expiry %,d B. The CAS write's checkpoint, with the file's "
              + "header, is %,d B: the table's %d snapshots in the structural codec, its pool of "
              + "%d manifests and their lists, and the day's committed ids.",
          COMMITS, recordBytes - expiryBytes, appendBytes / appends, mergeBytes / merges,
          expiryBytes, checkpointBytes, KEEP, pool);
      String files = String.format(
          "Iceberg's files for the same history, by Iceberg's writers: %d metadata.json files "
              + "of %,d B in all (uncompressed, Iceberg's default; %,d B gzipped), the last "
              + "%,d B, each holding every retained snapshot, the metadata log and the snapshot "
              + "log; and %d manifest lists, Avro, %,d B in all, %,d B for the %d snapshots the "
              + "expiry kept. The manifests are the same files in both.",
          metadataFiles, metadataBytes, metadataGzipBytes, lastMetadataBytes, COMMITS,
          allLists, retainedLists, table.snapshots().size());
      String compared = String.format(
          "Over the day Iceberg writes %,d B of table metadata and the catalog %,d B (its "
              + "records, the CAS write's checkpoint and GC record), %d times less (%d with "
              + "Iceberg's metadata gzipped). A reader at the end of the day fetches the catalog "
              + "file, %,d B, where Iceberg's reader fetches the last metadata.json, %,d B, and "
              + "the head's manifest list, %,d B.",
          icebergWrote, catalogWrote, icebergWrote / catalogWrote,
          (metadataGzipBytes + allLists) / catalogWrote, log.file.length, lastMetadataBytes,
          listBytes.get(head));
      return log.scenario(
          "a-day-of-commits",
          "A table after a day of commits: Spark appending a file every 14.4 minutes to one "
              + "inline-ML table in the structural codec, the table merging its manifests into "
              + "one once there are 10 (commit.manifest.min-count-to-merge), an expiry after the "
              + "90th commit keeping the newest 50 snapshots. The file is the last CAS write's: "
              + "a checkpoint of the table after the expiry, a GC record, then the day's last ten "
              + "commits. The notes measure the day against the files Iceberg writes for it.",
          List.of(history, files, compared),
          List.of(structuralView(atCas.state().inlineMetadata(atCas.state().tableId(events)),
              inlineMetadata(atCas.state(), events))),
          read -> {
            CatalogState catalog = read.state();
            TableMetadata replayed = inlineMetadata(catalog, events);
            expect(replayed.snapshots().size(), COMMITS - EXPIRE_AFTER + KEEP, "snapshots");
            expect(replayed.currentSnapshot().snapshotId(), head, "the head");
            expect(paths(catalog.inlineManifests(id, head)), paths(list), "the head's list");
            expect(replayed.currentSnapshot().summary().get("iceberg-version"), ICEBERG_VERSION,
                "the head's iceberg-version, kept from its parent's summary");
            expect(replayed.snapshots().stream().map(Snapshot::snapshotId)
                    .collect(Collectors.toList()),
                this.iceberg.snapshots().stream().map(Snapshot::snapshotId)
                    .collect(Collectors.toList()),
                "the snapshots Iceberg's metadata.json holds");
            expect(replayed.currentSnapshot().summary(), this.iceberg.currentSnapshot().summary(),
                "the head's summary in Iceberg's metadata.json");
          });
    }
  }

  /** A version 4 UUID from {@code random}, as {@code UUID.randomUUID} makes one. */
  private static UUID uuidV4(Random random) {
    long msb = (random.nextLong() & ~0xF000L) | 0x4000L;
    long lsb = (random.nextLong() & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
    return new UUID(msb, lsb);
  }

  private static int gzipped(byte[] bytes) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
      gzip.write(bytes);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out.size();
  }

  /**
   * A CAS write whose GC record drops the oldest committed transaction ids, as every CAS write
   * does for ids older than the retention window, and records the horizon.
   */
  private static Scenario compactionWithCommittedSetGc() {
    Namespace bronze = Namespace.of("warehouse", "bronze");
    TableIdentifier events = TableIdentifier.of(bronze, "events");
    Log history = Log.of(emptyCatalog());
    history.append(txn(100), mut -> mut.createNamespace(WAREHOUSE), null);
    history.append(txn(101), mut -> mut.createNamespace(bronze), null);
    history.append(txn(102),
        mut -> mut.createTable(events, "s3://lake/warehouse/bronze/events/v1.metadata.json"),
        null);
    history.append(txn(103),
        mut -> mut.updateProperties(WAREHOUSE, Map.of("owner", "data-platform")), null);
    history.append(txn(104),
        mut -> mut.updateTable(events, "s3://lake/warehouse/bronze/events/v2.metadata.json"),
        null);
    Replica<CatalogState> base = history.state();
    long watermark = UuidV7.timestampMs(txn(101));
    Log log = Log.checkpoint(base)
        .gc(watermark,
            "GC: AdvanceHorizon drops the committed ids at or below its watermark (now - "
                + "fileio.catalog.committed.retention.ms, 30 minutes by default, kept below the "
                + "commit's own id) and records the largest dropped timestamp as "
                + "highest_dropped_timestamp_ms. A lookup of an id at or below it is unknown "
                + "(DedupHorizonExceededException), not 'absent': the commit may have landed "
                + "and aged out.")
        .append(base, txn(105),
            mut -> mut.updateTable(events, "s3://lake/warehouse/bronze/events/v3.metadata.json"),
            "The compacting commit's own record, UpdateTableLocation(events, version = 2). Its "
                + "id joins the committed set when replay applies it.");
    return log.scenario(
        "compaction-with-committed-set-gc",
        "A CAS write: the checkpoint holds two nested namespaces, a pointer table and a "
            + "namespace property, then a GC record and the commit's record follow. The "
            + "checkpoint's committed set (LogCheckpoint.committed) is the dedup set: UUIDv7s "
            + "cut into blocks on a grid over their timestamps, each block's entries newest first, "
            + "a varint gap (the first from the block's top) plus 10 random bytes each, which the "
            + "catalog scans without allocating. Click it to see the UUIDs. The checkpoint holds "
            + "the whole set the replay before it reached: a GC is a record in the log, never a "
            + "filter on a checkpoint.",
        List.of(),
        read -> {
          CatalogState state = read.state();
          expect(read.committed().horizon(), watermark, "horizon");
          expect(read.committed().contains(txn(105)), true, "the compacting commit");
          expect(read.committed().contains(txn(102)), true, "a retained id");
          try {
            read.committed().contains(txn(100));
            throw new AssertionError("expected an id below the horizon to be unknown");
          } catch (DedupHorizonExceededException expected) {
            // an id at or below the horizon is neither committed nor absent
          }
        });
  }

  /**
   * A CAS write whose checkpoint names a page of the committed set (an earlier PageOut sealed its
   * oldest block) and whose records seal the next block before the commit's own record.
   */
  private static Scenario compactionPagesCommittedSet() {
    Log history = Log.of(emptyCatalog());
    history.append(txn(100), mut -> mut.createNamespace(WAREHOUSE), null);
    for (int i = 1; i < 48; i++) {
      int n = i;
      history.append(txn(100 + i),
          mut -> mut.updateProperties(WAREHOUSE, Map.of("batch", String.valueOf(n))), null);
    }
    PageOut first = seal(history.state(), "the history");
    history.pageOut(first, null);
    Replica<CatalogState> base = history.state();
    PageOut second = seal(base, "the history after one page");
    Log log = Log.checkpoint(base)
        .pageOut(second,
            "PageOut(level, index, count, digest): seals the oldest inline block of the committed "
                + "set into its page, an object beside the catalog's (<catalog>.committed/<level>-"
                + "<index>-<digest>) that the compacting writer put before this write, and raises "
                + "the floor to the block's top. Replay applies it only if the oldest block is "
                + "still the one its writer paged (node, count, digest); it never reads the page.")
        .append(base, txn(200),
            mut -> mut.updateProperties(WAREHOUSE, Map.of("batch", "last")),
            "The compacting commit's own record. Its id is above the floor the PageOut raised, "
                + "since a compactor seals only blocks whose top is below its own id.");
    long floor = second.top();
    return log.scenario(
        "compaction-pages-committed-set",
        "A CAS write that pages the committed set (docs/COMMITTED_PAGING.md). The checkpoint's "
            + "committed set has a horizon of 0, a floor (floor_ms: replay admits no record at or "
            + "below it), one page reference (CommittedPageRef: the sealed block's node, its ids, "
            + "its newest id, and the digest that names the page) and the inline blocks above the "
            + "floor. The records seal the next block, then the commit's own record follows. The "
            + "blocks here hold at most 16 ids, as every test suite cuts them "
            + "(intentlog.committed.block.ids); the format's N is 65,536.",
        List.of(),
        read -> {
          expect(read.committed().floor(), floor, "floor");
          expect(read.committed().pages().size(), 2, "pages");
          expect(read.committed().contains(txn(200)), true, "the compacting commit");
          try {
            read.committed().contains(txn(100));
            throw new AssertionError("expected a paged id to need its page");
          } catch (PagedOutException expected) {
            expect(expected.page(), read.committed().pages().get(0), "the page of a paged id");
          }
        });
  }

  /** The PageOut that seals the oldest block of {@code state}'s committed set. */
  private static PageOut seal(Replica<CatalogState> state, String what) {
    CommittedSet.Seal seal = state.committed().sealable(Long.MAX_VALUE);
    if (seal == null) {
      throw new AssertionError("the committed set of " + what + " has one block (N = "
          + CommittedSetCodec.BLOCK_IDS + "): the fixtures run with intentlog.committed.block.ids"
          + " = 16");
    }
    return seal.record();
  }

  // ============================================================
  // Building catalog files
  // ============================================================

  /**
   * A catalog file as writers build it: a header and checkpoint, then records, each the
   * transaction a writer makes for a change to the snapshot it read.
   */
  private static final class Log {
    /** Every fixture file's incarnation, so that the fixtures stay the same when regenerated. */
    private static final long INCARNATION = 0x1CA7A106F11E5EEDL;

    private byte[] file;
    private final List<Note> notes = new ArrayList<>();

    private Log(byte[] file) {
      this.file = file;
    }

    /** A file of a checkpoint of {@code state} and no records. */
    static Log checkpoint(Replica<CatalogState> state) {
      return new Log(AtomicFileLog.encode(INCARNATION, checkpointBytes(state), List.of()));
    }

    /** A file of a checkpoint of {@code state}, to build a later state with records. */
    static Log of(Replica<CatalogState> state) {
      return checkpoint(state);
    }

    /**
     * A CAS write of the change {@code change} makes to {@code base}: a checkpoint of {@code
     * base} and the change's record.
     */
    static Log cas(Replica<CatalogState> base, UUID id, Consumer<CatalogMutation> change,
        String note) {
      return checkpoint(base).append(base, id, change, note);
    }

    /** Appends a GC record that drops the committed ids at or below {@code watermark}. */
    Log gc(long watermark, String note) {
      return appendRecord(LogEnvelope.encodeAdvanceHorizon(watermark), note);
    }

    /** Appends a PageOut record. */
    Log pageOut(PageOut record, String note) {
      return appendRecord(LogEnvelope.encodePageOut(record), note);
    }

    /** Appends the record of a writer that read the current state. */
    Log append(UUID id, Consumer<CatalogMutation> change, String note) {
      return append(state(), id, change, note);
    }

    /** Appends the record of a writer that read {@code snapshot}. */
    Log append(Replica<CatalogState> snapshot, UUID id, Consumer<CatalogMutation> change,
        String note) {
      return append(snapshot, id, CatalogMutation.CreateCondition.NAME, change, note);
    }

    /** Appends the record of a writer that read {@code snapshot}, binding names by {@code by}. */
    Log append(Replica<CatalogState> snapshot, UUID id, CatalogMutation.CreateCondition by,
        Consumer<CatalogMutation> change, String note) {
      CatalogMutation mut = new CatalogMutation(snapshot, by);
      change.accept(mut);
      return appendRecord(
          ProtoCodec.encodeTransaction(new ProtoCodec.Transaction(id, mut.intention())), note);
    }

    private Log appendRecord(byte[] body, String note) {
      byte[] extended = AtomicFileLog.extend(file, body);
      if (note != null) {
        notes.add(new Note(file.length, extended.length, note));
      }
      file = extended;
      return this;
    }

    /** The catalog the file replays to. */
    Replica<CatalogState> state() {
      return replay(file);
    }

    Scenario scenario(String name, String description, List<String> fileNotes,
        Consumer<Replica<CatalogState>> check) {
      return scenario(name, description, fileNotes, List.of(), check);
    }

    Scenario scenario(String name, String description, List<String> fileNotes,
        List<StructuralView> views, Consumer<Replica<CatalogState>> check) {
      List<Note> all = new ArrayList<>(notes);
      for (String note : fileNotes) {
        all.add(new Note(-1, -1, note));
      }
      return new Scenario(name, description, file, all, views, check);
    }
  }

  private static Replica<CatalogState> replay(byte[] file) {
    return CatalogTestSupport.replay(file);
  }

  private static byte[] checkpointBytes(Replica<CatalogState> state) {
    return CatalogTestSupport.checkpoint(state.logId(), state.committed(), state.state());
  }

  private static Replica<CatalogState> emptyCatalog() {
    return new Replica<>(
        CatalogState.builder().setNextNamespaceId(1).setNextTableId(1).build(),
        CommittedSet.EMPTY,
        null,
        0,
        CATALOG_UUID);
  }

  /** A catalog holding namespace {@code warehouse}, created by an initialized catalog. */
  private static Replica<CatalogState> warehouse(int seq) {
    return Log.cas(emptyCatalog(), txn(1000 + seq), mut -> {}, null)
        .append(txn(2000 + seq), mut -> mut.createNamespace(WAREHOUSE), null)
        .state();
  }

  /**
   * A UUIDv7 transaction id, pinned: {@code n} seconds after the fixtures' epoch, its random bits
   * seeded by {@code n}.
   */
  private static UUID txn(int n) {
    return UuidV7.newUuidV7(PINNED_TS + n * 1000L, new Random(n));
  }

  // ============================================================
  // Inline table metadata
  // ============================================================

  /**
   * The delta a writer sends for the commit {@code updates} make to {@code table} in {@code
   * snapshot}: {@link InlineDeltaCodec#computeDelta} of the metadata before and after, as {@code
   * FileIOCatalog} stages it. Fails if the updates do not commit, or if replay of the computed
   * delta does not produce the same metadata.
   */
  private static byte[] writerDelta(Replica<CatalogState> snapshot, TableIdentifier table,
      List<InlineDeltaCodec.DeltaUpdate> updates, long lastUpdatedMillis) {
    byte[] intended = InlineDeltaCodec.encodeDelta(updates, lastUpdatedMillis,
        inlineMetadata(snapshot.state(), table), listSizes(snapshot, table));
    TableMetadata after =
        inlineMetadata(
            Log.of(snapshot).append(txn(9999), mut -> mut.updateTableInlineDelta(table, intended),
                null).state().state(),
            table);
    return writerDelta(snapshot, table, after);
  }

  /**
   * The delta a writer sends to commit {@code after} to {@code table} in {@code snapshot}. Fails
   * if the commit goes in full mode, or if replay of the delta does not produce {@code after}.
   */
  private static byte[] writerDelta(
      Replica<CatalogState> snapshot, TableIdentifier table, TableMetadata after) {
    TableMetadata before = inlineMetadata(snapshot.state(), table);
    // A writer sends manifest lists' paths whole (LogCatalog.stageUpdate)
    List<InlineDeltaCodec.DeltaUpdate> delta = InlineDeltaCodec.computeDelta(before, after, "");
    if (delta == null) {
      throw new AssertionError("computeDelta sends " + table + "'s commit in full mode");
    }
    byte[] bytes = InlineDeltaCodec.encodeDelta(
        delta, after.lastUpdatedMillis(), before, listSizes(snapshot, table));
    TableMetadata replayed =
        inlineMetadata(
            Log.of(snapshot).append(txn(9999), mut -> mut.updateTableInlineDelta(table, bytes),
                null).state().state(),
            table);
    if (!TableMetadataParser.toJson(replayed).equals(TableMetadataParser.toJson(after))) {
      throw new AssertionError("the computed delta of " + table + " replays differently:\n"
          + TableMetadataParser.toJson(after) + "\n" + TableMetadataParser.toJson(replayed)
          + "\n" + delta);
    }
    return bytes;
  }

  /** The size of the inline list {@code snapshot} holds for each snapshot of {@code table}. */
  private static java.util.function.LongToIntFunction listSizes(
      Replica<CatalogState> snapshot, TableIdentifier table) {
    CatalogState state = snapshot.state();
    Integer tblId = state.tableId(table);
    return id -> {
      List<String> list = tblId != null ? state.snapshotManifests(tblId).get(id) : null;
      return list != null ? list.size() : 0;
    };
  }

  /** An append moving main to it, {@code timestampDeltaMs} after the commit's last update. */
  private static List<InlineDeltaCodec.DeltaUpdate> appendToMain(
      long snapshotId, Long parentId, String manifestList, long timestampDeltaMs) {
    return List.of(append(snapshotId, parentId, manifestList, timestampDeltaMs), main(snapshotId));
  }

  /** An append snapshot of format version 2: no row lineage. */
  private static InlineDeltaCodec.AddSnapshotUpdate append(
      long snapshotId, Long parentId, String manifestList, long timestampDeltaMs) {
    Map<String, String> summary = new LinkedHashMap<>();
    summary.put("operation", "append");
    summary.put("added-data-files", "1");
    summary.put("added-records", "1024");
    // As its record states it: the totals and manifest counts replay derives where it lands,
    // as an append's are, are left out
    return new InlineDeltaCodec.AddSnapshotUpdate(
        snapshotId, manifestList, summary, false, List.of(), timestampDeltaMs, null, null,
        parentId, null, null, null);
  }

  /** {@code add} with {@code summary} and {@code footprint}, stated as it is. */
  private static InlineDeltaCodec.AddSnapshotUpdate with(
      InlineDeltaCodec.AddSnapshotUpdate add, Map<String, String> summary, Footprint footprint) {
    return add.stated
        ? new InlineDeltaCodec.AddSnapshotUpdate(
            add.snapshotId, add.manifestListSuffix, summary, true, add.absentCounts,
            add.inheritsParentExtra, add.droppedExtra, add.timestampDeltaMs, add.schemaId,
            add.addedRows, add.parentSnapshotId, add.firstRowId, add.keyId, footprint)
        : new InlineDeltaCodec.AddSnapshotUpdate(
            add.snapshotId, add.manifestListSuffix, summary, add.timestampDeltaMs, add.schemaId,
            add.addedRows, add.parentSnapshotId, add.firstRowId, add.keyId, footprint);
  }

  /** {@code add} as an {@code operation}, with its producer's footprint. */
  private static InlineDeltaCodec.AddSnapshotUpdate withFootprint(
      InlineDeltaCodec.AddSnapshotUpdate add, String operation, Footprint footprint) {
    Map<String, String> summary = new LinkedHashMap<>(add.summary);
    summary.put("operation", operation);
    return with(add, summary, footprint);
  }

  /** A compaction's footprint: no delete files added in day {@code day} of the demo spec. */
  private static Footprint compactionOfDay(int day) {
    ByteBuffer value =
        ByteBuffer.allocate(4).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(0, day);
    return Footprint.validated(
        List.of(
            new Footprint.Check(
                org.apache.iceberg.CommitFootprint.Check.Kind.NO_DELETES_ADDED,
                Footprint.Scope.partitions(List.of(new Footprint.Partition(0, List.of(value)))))));
  }

  private static InlineDeltaCodec.SetSnapshotRefUpdate main(long snapshotId) {
    return new InlineDeltaCodec.SetSnapshotRefUpdate("main", snapshotId, "branch", 0, 0L, 0L);
  }

  /** A data manifest of one file in day {@code day} of the demo spec. */
  private static ManifestFile manifest(String path, long snapshotId, long sequenceNumber,
      int day) {
    ByteBuffer bound = ByteBuffer.allocate(4).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(0, day);
    return new ProtoCodec.DecodedManifestFile(
        path, 6_144L, 0, 0, sequenceNumber, sequenceNumber, snapshotId,
        1, 0, 0, 1_024L, 0L, 0L,
        List.of(new GenericPartitionFieldSummary(false, false, bound, bound)),
        null, null);
  }

  private static List<String> paths(List<ManifestFile> manifests) {
    return manifests.stream().map(ManifestFile::path).collect(Collectors.toList());
  }

  /**
   * {@code table}'s metadata as replay decodes it to apply a delta: under the synthetic location
   * that the committed metadata's log then names as its previous file.
   */
  /** The table's metadata at the location replay's metadata log records for its version. */
  private static TableMetadata replayBase(CatalogState state, TableIdentifier table) {
    int id = state.tableId(table);
    return InlineMetadataCodecs.byTag(state.inlineMetadataCodec(id))
        .decodeFull(state.inlineMetadata(id), LogCatalog.metadataLocation(state, table));
  }

  private static TableMetadata inlineMetadata(CatalogState state, TableIdentifier table) {
    int id = state.tableId(table);
    return InlineMetadataCodecs.byTag(state.inlineMetadataCodec(id))
        .decodeFull(state.inlineMetadata(id), null);
  }

  private static Schema demoSchema() {
    return new Schema(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.required(2, "ts", Types.TimestampType.withZone()),
        Types.NestedField.optional(3, "category", Types.StringType.get()),
        Types.NestedField.optional(4, "amount", Types.DecimalType.of(12, 2)),
        Types.NestedField.optional(5, "tags",
            Types.ListType.ofOptional(7, Types.StringType.get())),
        Types.NestedField.optional(6, "payload", Types.StringType.get()));
  }

  /**
   * A table's first metadata, format version 2, day-partitioned on ts, with the UUID and
   * last-updated-ms pinned so the encoding is the same on every run.
   */
  private static TableMetadata tableMetadata(
      String tableUuid, String location, Map<String, String> extraProps) {
    Schema schema = demoSchema();
    Map<String, String> props = new LinkedHashMap<>();
    props.put("write.format.default", "parquet");
    props.put("write.parquet.compression-codec", "zstd");
    props.put("write.target-file-size-bytes", "536870912");
    props.put("owner", "data-platform");
    props.putAll(extraProps);
    return TableMetadata.buildFromEmpty()
        .setLocation(location)
        .setCurrentSchema(schema, /* lastColumnId */ 7)
        .addPartitionSpec(PartitionSpec.builderFor(schema).day("ts").build())
        .addSortOrder(SortOrder.unsorted())
        .setProperties(props)
        .assignUUID(tableUuid)
        .setLastUpdatedMillis(PINNED_TS)
        .discardChanges()
        .build();
  }

  /** The explorer's view of gzip-codec metadata: the JSON, and the gzip envelope as a segment. */
  private static StructuralView gzipView(byte[] gzipBytes, TableMetadata meta) {
    String json = TableMetadataParser.toJson(meta);
    return new StructuralView(
        gzipBytes,
        prettyJson(json),
        List.of(new StructuralSegment(
            "gzip-wrapped JSON (decompresses to " + json.length() + " bytes of TableMetadata)",
            gzipBytes)));
  }

  /** The explorer's view of structural-codec metadata: the JSON, and a segment per field. */
  private static StructuralView structuralView(byte[] structBytes, TableMetadata meta) {
    return new StructuralView(
        structBytes, prettyJson(TableMetadataParser.toJson(meta)), structuralSegments(structBytes));
  }

  private static String prettyJson(String json) {
    try {
      com.fasterxml.jackson.databind.ObjectMapper mapper =
          new com.fasterxml.jackson.databind.ObjectMapper();
      return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(mapper.readTree(json));
    } catch (IOException e) {
      return json;
    }
  }

  /**
   * The top-level segments of a structural payload ({@link StructuralInlineMetadataCodec}): after
   * gunzip, a varint layout version, the JSON without snapshots and metadata log, then the
   * snapshot and metadata-log blocks, each after a varint length. The blocks are not opened.
   */
  private static List<StructuralSegment> structuralSegments(byte[] gzipped) {
    byte[] inner = InlineMetadataIO.gunzip(gzipped);
    List<StructuralSegment> out = new ArrayList<>();
    int[] pos = {0};
    long version = segmentVarint(inner, pos, out, "format_version");
    if (version != StructuralInlineMetadataCodec.FORMAT_VERSION) {
      throw new AssertionError("structural layout version " + version);
    }
    long jsonLength = segmentVarint(inner, pos, out, "json_len");
    segment(inner, pos, (int) jsonLength, out,
        "stripped_json (TableMetadata minus snapshots and metadata-log)");
    long snapLength = segmentVarint(inner, pos, out, "snap_block_len");
    segment(inner, pos, (int) snapLength, out,
        snapLength == 1
            ? "snap_block (empty: N=0)"
            : "snap_block (columnar: snapshot ids, parents, summaries, times, schema ids, "
                + "manifest-list templates)");
    long logLength = segmentVarint(inner, pos, out, "mdlog_block_len");
    segment(inner, pos, (int) logLength, out,
        logLength == 1
            ? "mdlog_block (empty: N=0)"
            : "mdlog_block (columnar: times and path templates of the metadata log)");
    return out;
  }

  private static long segmentVarint(byte[] buf, int[] pos, List<StructuralSegment> out,
      String label) {
    int start = pos[0];
    long value = 0;
    int shift = 0;
    byte b;
    do {
      b = buf[pos[0]++];
      value |= (long) (b & 0x7F) << shift;
      shift += 7;
    } while ((b & 0x80) != 0);
    out.add(new StructuralSegment(label + " (varint = " + value + ")",
        Arrays.copyOfRange(buf, start, pos[0])));
    return value;
  }

  private static void segment(byte[] buf, int[] pos, int length, List<StructuralSegment> out,
      String label) {
    out.add(new StructuralSegment(label, Arrays.copyOfRange(buf, pos[0], pos[0] + length)));
    pos[0] += length;
  }

  private static void expect(Object actual, Object expected, String what) {
    Object a = actual instanceof Number && expected instanceof Number
        ? (Object) ((Number) actual).longValue() : actual;
    Object e = actual instanceof Number && expected instanceof Number
        ? (Object) ((Number) expected).longValue() : expected;
    if (!java.util.Objects.equals(a, e)) {
      throw new AssertionError(what + ": expected " + expected + ", got " + actual);
    }
  }

  // ============================================================
  // JSON emission (no external dependency -- the schema/scenarios are simple)
  // ============================================================

  private static String emitJson(CatalogProto.Schema schema, List<Scenario> scenarios) {
    StringBuilder sb = new StringBuilder();
    sb.append("{\n");
    sb.append("  \"formatVersion\": ").append(AtomicFileLog.FORMAT_VERSION).append(",\n");
    sb.append("  \"readerVersion\": ").append(ProtoCodec.SUPPORTED_READER_VERSION).append(",\n");
    sb.append("  \"structuralFormatVersion\": ")
        .append(StructuralInlineMetadataCodec.FORMAT_VERSION).append(",\n");
    sb.append("  \"deflateProbe\": ").append(jsonString(deflateProbe())).append(",\n");
    sb.append("  \"schema\": ");
    appendSchemaJson(sb, schema);
    sb.append(",\n");
    sb.append("  \"scenarios\": [\n");
    for (int i = 0; i < scenarios.size(); i++) {
      Scenario s = scenarios.get(i);
      sb.append("    {\n");
      sb.append("      \"name\": ").append(jsonString(s.name)).append(",\n");
      sb.append("      \"description\": ").append(jsonString(s.description)).append(",\n");
      sb.append("      \"hex\": ").append(jsonString(toHex(s.bytes))).append(",\n");
      sb.append("      \"notes\": [\n");
      for (int j = 0; j < s.notes.size(); j++) {
        Note n = s.notes.get(j);
        sb.append("        {\"start\": ").append(n.start)
            .append(", \"end\": ").append(n.end)
            .append(", \"label\": ").append(jsonString(n.label)).append("}");
        sb.append(j < s.notes.size() - 1 ? ",\n" : "\n");
      }
      sb.append("      ]");
      if (!s.structuralViews.isEmpty()) {
        sb.append(",\n      \"structuralViews\": [\n");
        for (int v = 0; v < s.structuralViews.size(); v++) {
          StructuralView view = s.structuralViews.get(v);
          sb.append("        {\n");
          sb.append("          \"bytesHex\": ").append(jsonString(view.bytesHex)).append(",\n");
          sb.append("          \"recoveredJson\": ")
              .append(jsonString(view.recoveredJson)).append(",\n");
          sb.append("          \"compactSegments\": [\n");
          for (int j = 0; j < view.compactSegments.size(); j++) {
            StructuralSegment seg = view.compactSegments.get(j);
            sb.append("            {\"label\": ").append(jsonString(seg.label))
                .append(", \"hex\": ").append(jsonString(seg.hex))
                .append(", \"byteCount\": ").append(seg.byteCount).append("}");
            sb.append(j < view.compactSegments.size() - 1 ? ",\n" : "\n");
          }
          sb.append("          ]\n");
          sb.append("        }");
          sb.append(v < s.structuralViews.size() - 1 ? ",\n" : "\n");
        }
        sb.append("      ]");
      }
      sb.append("\n    }");
      sb.append(i < scenarios.size() - 1 ? ",\n" : "\n");
    }
    sb.append("  ]\n");
    sb.append("}\n");
    return sb.toString();
  }

  private static void appendSchemaJson(StringBuilder sb, CatalogProto.Schema schema) {
    String pad = "  ";
    sb.append("{\n");
    sb.append(pad).append("  \"messages\": {\n");
    int mi = 0;
    for (Map.Entry<String, CatalogProto.Message> e : schema.messages.entrySet()) {
      sb.append(pad).append("    ").append(jsonString(e.getKey())).append(": {\n");
      sb.append(pad).append("      \"fields\": [\n");
      List<CatalogProto.Field> fields = e.getValue().fields;
      for (int i = 0; i < fields.size(); i++) {
        CatalogProto.Field f = fields.get(i);
        sb.append(pad).append("        {")
            .append("\"number\": ").append(f.number)
            .append(", \"name\": ").append(jsonString(f.name))
            .append(", \"type\": ").append(jsonString(f.type))
            .append(", \"repeated\": ").append(f.repeated)
            .append(", \"packed\": ").append(f.packed)
            .append(", \"oneof\": ").append(f.oneof == null ? "null" : jsonString(f.oneof))
            .append(", \"comment\": ").append(jsonString(f.comment))
            .append("}");
        sb.append(i < fields.size() - 1 ? ",\n" : "\n");
      }
      sb.append(pad).append("      ]\n");
      sb.append(pad).append("    }");
      sb.append(++mi < schema.messages.size() ? ",\n" : "\n");
    }
    sb.append(pad).append("  },\n");
    sb.append(pad).append("  \"enums\": {\n");
    int ei = 0;
    for (Map.Entry<String, CatalogProto.EnumDef> e : schema.enums.entrySet()) {
      sb.append(pad).append("    ").append(jsonString(e.getKey())).append(": [\n");
      int vi = 0;
      for (Map.Entry<String, Integer> v : e.getValue().values.entrySet()) {
        sb.append(pad).append("      {")
            .append("\"name\": ").append(jsonString(v.getKey()))
            .append(", \"number\": ").append(v.getValue())
            .append("}");
        sb.append(++vi < e.getValue().values.size() ? ",\n" : "\n");
      }
      sb.append(pad).append("    ]");
      sb.append(++ei < schema.enums.size() ? ",\n" : "\n");
    }
    sb.append(pad).append("  }\n");
    sb.append(pad).append("}");
  }

  private static String jsonString(String s) {
    if (s == null) {
      return "null";
    }
    StringBuilder sb = new StringBuilder(s.length() + 2);
    sb.append('"');
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      switch (c) {
        case '"':
          sb.append("\\\"");
          break;
        case '\\':
          sb.append("\\\\");
          break;
        case '\n':
          sb.append("\\n");
          break;
        case '\r':
          sb.append("\\r");
          break;
        case '\t':
          sb.append("\\t");
          break;
        case '<':
          // Keeps "</script>" in a value from closing the fixtures block.
          sb.append("\\u003c");
          break;
        default:
          if (c < 0x20) {
            sb.append(String.format("\\u%04x", (int) c));
          } else {
            sb.append(c);
          }
          break;
      }
    }
    sb.append('"');
    return sb.toString();
  }

  static String toHex(byte[] bytes) {
    char[] hex = "0123456789abcdef".toCharArray();
    char[] out = new char[bytes.length * 2];
    for (int i = 0; i < bytes.length; i++) {
      out[i * 2] = hex[(bytes[i] >> 4) & 0x0F];
      out[i * 2 + 1] = hex[bytes[i] & 0x0F];
    }
    return new String(out);
  }

  // ============================================================
  // Data classes
  // ============================================================

  static final class Scenario {
    final String name;
    final String description;
    final byte[] bytes;
    final List<Note> notes;
    /**
     * One {@link StructuralView} per inline-TM bytes field carried in this scenario. The explorer
     * matches a clicked bytes node to its view by the hex of its bytes; other bytes fall back to
     * the standard "<N bytes>" display, or to the explorer's own decode.
     */
    final List<StructuralView> structuralViews;
    /** Checks the state the file replays to against the scenario's notes. */
    final Consumer<Replica<CatalogState>> check;

    Scenario(String name, String description, byte[] bytes, List<Note> notes,
        List<StructuralView> structuralViews, Consumer<Replica<CatalogState>> check) {
      this.name = name;
      this.description = description;
      this.bytes = bytes;
      this.notes = notes;
      this.structuralViews = structuralViews;
      this.check = check;
    }
  }

  /**
   * Decoded preview of an inline-TM bytes record: the recovered canonical JSON plus labelled
   * segments of its (gzip-decompressed) wire layout, keyed by {@link #bytesHex}.
   */
  static final class StructuralView {
    final String bytesHex;
    final String recoveredJson;
    final List<StructuralSegment> compactSegments;

    StructuralView(byte[] bytes, String recoveredJson, List<StructuralSegment> compactSegments) {
      this.bytesHex = toHex(bytes);
      this.recoveredJson = recoveredJson;
      this.compactSegments = compactSegments;
    }
  }

  static final class StructuralSegment {
    final String label;
    final String hex;
    final int byteCount;

    StructuralSegment(String label, byte[] bytes) {
      this.label = label;
      this.hex = toHex(bytes);
      this.byteCount = bytes.length;
    }
  }

  /** A note on bytes {@code [start, end)}, or on the whole file if both are -1. */
  static final class Note {
    final int start;
    final int end;
    final String label;

    Note(int start, int end, String label) {
      this.start = start;
      this.end = end;
      this.label = label;
    }
  }
}
