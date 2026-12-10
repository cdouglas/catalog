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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.WeakHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.ViewMetadata;
import org.intentlog.Replica;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The generated blocks of the format manual ({@code docs/manual}). A page marks each block
 * {@code <!-- generated: KIND ARGS -->} ... {@code <!-- end generated -->}, and this class
 * computes its content from the code: field tables from catalog.proto ({@link CatalogProto}),
 * byte dumps of records a writer stages ({@link CatalogMutation}, encoded by {@link ProtoCodec}),
 * replay's verdicts on them after other writers' changes (each action's own {@code verify} and
 * {@code explain} on the state where it lands), the stamps a record's witness reads beside those
 * that changed (a grid), and the conflict encodings' stamp layouts and buckets. {@link
 * TestManual} fails when a page's blocks are stale.
 *
 * <pre>
 *   mvn test -Dtest=ManualFixtures -Dmanual.regenerate=true
 * </pre>
 */
class ManualFixtures {

  static final Path MANUAL = Paths.get(System.getProperty("repo.root", ".."), "docs/manual");
  static final Path EXPLORER =
      Paths.get(System.getProperty("repo.root", ".."), "docs/format-explorer/index.html");

  static final Pattern BLOCK =
      Pattern.compile(
          "(^<!-- generated: ([^>]*?) -->\\n)(.*?)(^<!-- end generated -->)",
          Pattern.DOTALL | Pattern.MULTILINE);

  private static final Namespace NS = Namespace.of("ns");
  /** An empty child of {@link #NS}, which {@link #tableSetup} creates. */
  private static final Namespace OLD = Namespace.of("ns", "old");
  private static final TableIdentifier T = TableIdentifier.of("ns", "t");
  /** The table a catalog transaction example reads ({@link #transactionSetup}). */
  private static final TableIdentifier S = TableIdentifier.of("ns", "s");
  /** The name the create examples bind. */
  private static final TableIdentifier U = TableIdentifier.of("ns", "u");
  /** The uuid of the view examples' metadata, fixed so its bytes repeat. */
  private static final String VIEW_UUID = "2f6b9e1a-7c3d-4e8b-a5f0-9d1c3b7e4a62";
  /** The metadata file of the pointer commit the {@code location-update} example stages. */
  private static final String T_LOCATION = "mem:///w/ns/t/metadata/00005-t.metadata.json";
  /** The metadata file a pointer writer's create of {@link #U} names. */
  private static final String U_LOCATION = "mem:///w/ns/u/metadata/00000-u.metadata.json";
  /** The name the rename examples move {@link #T} to. */
  private static final TableIdentifier V = TableIdentifier.of("ns", "v");
  /** The view the view examples change ({@link #viewSetup}). */
  private static final TableIdentifier W = TableIdentifier.of("ns", "w");
  /** The name the view rename examples move {@link #W} to. */
  private static final TableIdentifier Y = TableIdentifier.of("ns", "y");
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.required(2, "category", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("category").build();
  /** The partitions the examples write in. */
  private static final List<String> CATEGORIES = List.of("books", "music", "poetry");
  /** The catalog object of {@link #writer}'s catalogs. */
  private static final String CATALOG = "mem:///w/catalog-c";
  /** The time a generated delta says it was made, so its bytes repeat. */
  private static final long DELTA_MILLIS = 1_767_225_600_000L; // 2026-01-01T00:00:00Z

  @Test
  @EnabledIfSystemProperty(named = "manual.regenerate", matches = "true")
  void regenerate() throws IOException {
    for (Path page : pages()) {
      String text = Files.readString(page);
      String filled = fill(page, text);
      if (!filled.equals(text)) {
        Files.writeString(page, filled);
      }
    }
  }

  /** The manual's pages. */
  static List<Path> pages() {
    try (Stream<Path> files = Files.walk(MANUAL)) {
      return files.filter(p -> p.toString().endsWith(".md")).sorted().collect(Collectors.toList());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * {@code text}, the page at {@code page}, with every generated block computed afresh. Iceberg's
   * snapshot producers write the build of Iceberg in every summary, which the examples' inline
   * tables carry gzipped: while it computes them, that is a fixed one, so that the blocks do not move
   * when the fork is published again.
   */
  static String fill(Path page, String text) {
    String build = org.apache.iceberg.EnvironmentContext.get().get("iceberg-version");
    org.apache.iceberg.EnvironmentContext.put(
        "iceberg-version", FormatExplorerFixtures.ICEBERG_VERSION);
    try {
      Matcher m = BLOCK.matcher(text);
      StringBuilder out = new StringBuilder();
      while (m.find()) {
        String content = block(page, m.group(2).trim());
        // a blank line on each side: Obsidian renders a table directly after a comment as text
        m.appendReplacement(
            out, Matcher.quoteReplacement(m.group(1) + "\n" + content + "\n" + m.group(4)));
      }
      m.appendTail(out);
      return out.toString();
    } finally {
      if (build != null) {
        org.apache.iceberg.EnvironmentContext.put("iceberg-version", build);
      } else {
        org.apache.iceberg.EnvironmentContext.remove("iceberg-version");
      }
    }
  }

  static String block(Path page, String spec) {
    String[] words = spec.split("\\s+");
    switch (words[0]) {
      case "fields":
        return fields(words[1]);
      case "dump":
        return words.length > 2
            ? dump(page, words[1], words[2], words.length > 3 ? Integer.parseInt(words[3]) : 1,
                words.length > 4 ? Integer.parseInt(words[4]) : Integer.MAX_VALUE)
            : dump(page, words[1]);
      case "judge":
        return judge(words[1], List.of(words).subList(2, words.length));
      case "grid":
        return grid(words[1], words[2], words[3]);
      case "layout":
        return layout();
      case "buckets":
        return buckets();
      case "stamps":
        return stamps(words[1]);
      case "wire":
        return wire(List.of(words).subList(1, words.length));
      case "footprint":
        return footprint(words[1]);
      default:
        throw new IllegalArgumentException("Unknown generated block: " + spec);
    }
  }

  // ============================================================
  // Tables
  // ============================================================

  /**
   * A markdown table with each column padded to its widest cell, as an editor's formatter writes
   * one, so that a page saved by one keeps its generated tables as they are. {@code align} has a
   * character a column: {@code r} right-aligned, anything else left. A cell's width is its code
   * points.
   */
  static String table(String align, List<String> header, List<List<String>> rows) {
    int[] widths = new int[header.size()];
    for (int c = 0; c < widths.length; c++) {
      widths[c] = Math.max(3, width(header.get(c)));
      for (List<String> row : rows) {
        widths[c] = Math.max(widths[c], width(row.get(c)));
      }
    }
    StringBuilder out = new StringBuilder();
    line(out, header, widths, align);
    List<String> rule = new ArrayList<>();
    for (int c = 0; c < widths.length; c++) {
      rule.add(align.charAt(c) == 'r' ? "-".repeat(widths[c] - 1) + ":" : "-".repeat(widths[c]));
    }
    line(out, rule, widths, align);
    for (List<String> row : rows) {
      line(out, row, widths, align);
    }
    return out.toString();
  }

  private static void line(StringBuilder out, List<String> cells, int[] widths, String align) {
    for (int c = 0; c < cells.size(); c++) {
      String pad = " ".repeat(widths[c] - width(cells.get(c)));
      out.append(c == 0 ? "| " : " | ")
          .append(align.charAt(c) == 'r' ? pad + cells.get(c) : cells.get(c) + pad);
    }
    out.append(" |\n");
  }

  private static int width(String cell) {
    return cell.codePointCount(0, cell.length());
  }

  // ============================================================
  // Field tables, from catalog.proto
  // ============================================================

  static String fields(String messageName) {
    CatalogProto.Schema schema = CatalogProto.schema();
    CatalogProto.Message message = schema.messages.get(messageName);
    if (message == null) {
      throw new IllegalArgumentException("No proto declares message " + messageName);
    }
    String proto = logMessages().contains(messageName) ? "log.proto" : "catalog.proto";
    List<List<String>> rows = new ArrayList<>();
    for (CatalogProto.Field field : message.fields) {
      String payload = CatalogProto.PAYLOADS.get(messageName + "." + field.name);
      String type = payload != null
          ? "bytes (catalog.proto's " + payload + ")"
          : (field.repeated && !field.type.startsWith("map<") ? "repeated " : "")
              + field.type + (packed(schema, field) ? " (packed)" : "");
      if (field.oneof != null) {
        type = type + ", oneof `" + field.oneof + "`";
      }
      String comment = field.comment == null ? "" : field.comment.replaceAll("\\s+", " ").trim();
      rows.add(List.of(Integer.toString(field.number), "`" + field.name + "`", type,
          comment.replace("|", "\\|")));
    }
    return table("rlll", List.of("#", "Field", "Type", proto + " says"), rows);
  }

  private static Set<String> logMessages;

  /** The messages log.proto declares, the envelope's. */
  private static synchronized Set<String> logMessages() {
    if (logMessages == null) {
      try {
        logMessages = Set.copyOf(CatalogProto.parse(
            Files.readString(CatalogProto.LOG_PROTO_FILE)).messages.keySet());
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return logMessages;
  }

  private static final java.util.Set<String> NUMERIC = java.util.Set.of("int32", "int64",
      "uint32", "uint64", "sint32", "sint64", "bool", "fixed32", "fixed64", "sfixed32",
      "sfixed64", "float", "double");

  /** Whether a repeated field is packed: only numbers and enums can be, by proto3's default. */
  static boolean packed(CatalogProto.Schema schema, CatalogProto.Field field) {
    return field.repeated && field.packed
        && (NUMERIC.contains(field.type) || schema.enums.containsKey(field.type));
  }

  // ============================================================
  // Examples: records a writer stages, and their bytes
  // ============================================================

  /**
   * A record's actions as a writer stages them, after a setup, and the store it was staged on;
   * {@code action} is its only action, or null for a record of several (a catalog transaction's).
   */
  static final class Staged {
    final InMemoryAtomicFileIO io;
    final List<ProtoCodec.Action> actions;
    final ProtoCodec.Action action;
    /** How another writer opens the catalog: as the example's writer did. */
    final LocalCatalogMode mode;

    Staged(InMemoryAtomicFileIO io, ProtoCodec.Action action) {
      this(io, List.of(action), LocalCatalogMode.APPEND_ML);
    }

    Staged(InMemoryAtomicFileIO io, List<ProtoCodec.Action> actions) {
      this(io, actions, LocalCatalogMode.APPEND_ML);
    }

    Staged(InMemoryAtomicFileIO io, List<ProtoCodec.Action> actions, LocalCatalogMode mode) {
      this.io = io;
      this.actions = actions;
      this.action = actions.size() == 1 ? actions.get(0) : null;
      this.mode = mode;
    }

    /** A second writer of the same catalog, to land a change before the staged record does. */
    LogCatalog other(String encoding) {
      return writer(io, encoding, mode);
    }

    /**
     * The catalog's state where the staged record lands now, read afresh; an empty catalog's, before
     * its log exists (a first record's).
     */
    CatalogState.Builder landing() {
      CatalogLog log = CatalogTestSupport.log(io, CATALOG);
      return (io.newInputFile(CATALOG).exists() ? log.read() : log.empty()).state().toBuilder();
    }

    /** Replay's verdict on the staged record where it lands now: null if it applies. */
    String verdict() {
      CatalogState.Builder landing = landing();
      if (action != null) {
        return action.verify(landing) ? null : action.explain(landing);
      }
      ProtoCodec.CatalogIntention intention = new ProtoCodec.CatalogIntention(actions);
      return intention.verify(landing) ? null : intention.explain(landing);
    }

    /** The name of the table with id {@code id} in the catalog it was staged on. */
    String tableName(int id) {
      CatalogState state = CatalogTestSupport.log(io, CATALOG).read().state();
      for (TableIdentifier table : List.of(T, S)) {
        if (Integer.valueOf(id).equals(state.tableId(table))) {
          return table.toString();
        }
      }
      throw new IllegalStateException("No example table has id " + id);
    }
  }

  private static LogCatalog writer(InMemoryAtomicFileIO io, String encoding) {
    return writer(io, encoding, LocalCatalogMode.APPEND_ML);
  }

  /** A writer of the catalog at {@link #CATALOG} in {@code mode}: inline ({@code APPEND_ML}) or not. */
  private static LogCatalog writer(InMemoryAtomicFileIO io, String encoding, LocalCatalogMode mode) {
    return writer(io, encoding, mode, Map.of());
  }

  /** {@link #writer}, with {@code extra} catalog properties. */
  private static LogCatalog writer(InMemoryAtomicFileIO io, String encoding, LocalCatalogMode mode,
      Map<String, String> extra) {
    Map<String, String> props = new HashMap<>(extra);
    props.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
    // the manual documents the defaults; an inline manifest's bytes are its writer's, which vary
    props.putIfAbsent(LogCatalog.INLINE_MANIFEST_CONTENT, "false");
    Random ids;
    synchronized (SNAPSHOT_IDS) {
      ids = SNAPSHOT_IDS.computeIfAbsent(io, store -> new Random(SNAPSHOT_SEED));
    }
    return mode.catalog(io, "mem:///w", "c", props).snapshotIds(() -> {
      synchronized (ids) {
        return ids.nextLong() & Long.MAX_VALUE;
      }
    });
  }

  /**
   * The snapshot ids of each store's writers, one seeded sequence a store, so that an example's
   * bytes repeat and two writers of a store never draw one id ({@link LogCatalog#snapshotIds}).
   */
  private static final Map<InMemoryAtomicFileIO, Random> SNAPSHOT_IDS = new WeakHashMap<>();
  private static final long SNAPSHOT_SEED = 20260101L;

  /** A data file of one row in partition {@code category}. */
  private static DataFile file(String name, String category) {
    return DataFiles.builder(SPEC)
        .withPath("mem:///data/" + name + ".parquet")
        .withPartitionPath("category=" + category)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  /**
   * Namespace {@code ns} (id 1) holding inline table {@code ns.t} (id 1), partitioned by {@code
   * category}: created (version 1), an append to main in {@code books} (2) and one in {@code music}
   * (3), and branch {@code b} on main's head (4); and child namespace {@code ns.old} (id 2), which
   * is empty. {@code ns} ends at version 3: created, then a child and a table created in it.
   */
  private static LogCatalog tableSetup(InMemoryAtomicFileIO io, String encoding) {
    return tableSetup(io, encoding, LocalCatalogMode.APPEND_ML);
  }

  /** {@link #tableSetup} by a writer in {@code mode}: with {@code APPEND}, a pointer table. */
  private static LogCatalog tableSetup(
      InMemoryAtomicFileIO io, String encoding, LocalCatalogMode mode) {
    LogCatalog a = writer(io, encoding, mode);
    a.createNamespace(NS);
    a.createNamespace(OLD);
    Table table = a.createTable(T, SCHEMA, SPEC);
    table.newFastAppend().appendFile(file("f1", "books")).commit();
    table.newFastAppend().appendFile(file("f2", "music")).commit();
    table.manageSnapshots().createBranch("b").commit();
    return a;
  }

  /**
   * {@link #tableSetup}, and table {@code ns.s}, partitioned by {@code category} too: created
   * (version 1), and an append to main in {@code books} (2).
   */
  private static LogCatalog transactionSetup(InMemoryAtomicFileIO io, String encoding) {
    LogCatalog a = tableSetup(io, encoding);
    a.createTable(S, SCHEMA, SPEC).newFastAppend().appendFile(file("s1", "books")).commit();
    return a;
  }

  /** The examples by name: each stages one record on {@link #tableSetup} under an encoding. */
  private static final Map<String, Function<String, Staged>> EXAMPLES = new LinkedHashMap<>();

  static {
    EXAMPLES.put("read-witness", encoding -> stage(encoding, m -> m.readRef(T, "main"),
        ProtoCodec.ReadTableAction.class));
    EXAMPLES.put("read-pin", encoding -> stage(encoding, m -> m.readTable(T),
        ProtoCodec.ReadTableAction.class));
    EXAMPLES.put("property-delta", encoding -> stage(encoding,
        m -> m.updateTableInlineDelta(T,
            CatalogTestSupport.propertyDelta("retention", "7d", DELTA_MILLIS)),
        ProtoCodec.UpdateTableInlineAction.class));
    EXAMPLES.put("property-delta-by-key", encoding -> stage(encoding,
        m -> m.updateTableInlineDelta(T,
            CatalogTestSupport.propertyDelta("retention", "7d", DELTA_MILLIS, true)),
        ProtoCodec.UpdateTableInlineAction.class));
    // Records that bind a name, each under either create condition ({@link #byCondition})
    byCondition("namespace", m -> m.createNamespace(Namespace.of("ns", "new")),
        ProtoCodec.CreateNamespaceAction.class);
    byCondition("create-table", m -> m.createTable(U, U_LOCATION),
        ProtoCodec.CreateTableAction.class);
    byCondition("create-table-inline",
        m -> m.createTableInline(U, newTableMetadata(), InlineMetadataCodecs.STRUCTURAL.tag()),
        ProtoCodec.CreateTableInlineAction.class);
    byCondition("rename-table", m -> m.renameTable(T, V), ProtoCodec.RenameTableAction.class);
    // Views: a create of ns.u, and changes to view ns.w ({@link #viewSetup})
    byCondition("create-view", m -> m.createView(U, viewMetadata(U, "select 1", Map.of())),
        ProtoCodec.CreateViewAction.class);
    EXAMPLES.put("update-view", encoding -> stage(encoding, ManualFixtures::viewSetup,
        m -> m.updateView(W, viewMetadata(W, "select id, category from ns.t", Map.of())),
        ProtoCodec.UpdateViewAction.class));
    EXAMPLES.put("update-view-properties", encoding -> stage(encoding, ManualFixtures::viewSetup,
        m -> m.changeViewProperties(W, 1,
            new ViewPropertyChange(Map.of("comment", "sales"), List.of())),
        ProtoCodec.UpdateViewAction.class));
    EXAMPLES.put("update-view-properties-by-key", encoding -> stageByKey(encoding,
        ManualFixtures::viewSetup, m -> m.changeViewProperties(W, 1,
            new ViewPropertyChange(Map.of("comment", "sales"), List.of())),
        ProtoCodec.UpdateViewAction.class));
    EXAMPLES.put("drop-view", encoding -> stage(encoding, ManualFixtures::viewSetup,
        m -> m.dropView(W), ProtoCodec.DropViewAction.class));
    byCondition("rename-view", ManualFixtures::viewSetup, m -> m.renameView(W, Y),
        ProtoCodec.RenameViewAction.class);
    // A pointer table's commit: ns.t kept in metadata files, by writers that do not inline
    EXAMPLES.put("location-update", encoding -> {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog a = tableSetup(io, encoding, LocalCatalogMode.APPEND);
      CatalogMutation mutation = new CatalogMutation(a.log().read()).updateTable(T, T_LOCATION);
      return new Staged(io, List.of(only(mutation.intention().actions(),
          ProtoCodec.UpdateTableLocationAction.class)), LocalCatalogMode.APPEND);
    });
    // The catalog's first record, as a writer that creates the catalog writes it: the encoding,
    // then the paging, judged on an empty catalog
    EXAMPLES.put("set-encoding", encoding -> new Staged(new InMemoryAtomicFileIO(),
        List.of(firstRecord().get(0))));
    EXAMPLES.put("set-paging", encoding -> new Staged(new InMemoryAtomicFileIO(),
        List.of(firstRecord().get(1))));
    // Records judged by an entry's version: each holds what it changes to the version read
    EXAMPLES.put("drop-namespace", encoding -> stage(encoding, m -> m.dropNamespace(OLD),
        ProtoCodec.DropNamespaceAction.class));
    EXAMPLES.put("set-property", encoding -> stage(encoding,
        m -> m.updateProperties(NS, Map.of("comment", "sales")),
        ProtoCodec.SetNamespacePropertyAction.class));
    EXAMPLES.put("remove-property", encoding -> stage(encoding,
        a -> a.setProperties(NS, Map.of("comment", "sales")),
        m -> m.updateProperties(NS, removal("comment")),
        ProtoCodec.RemoveNamespacePropertyAction.class));
    // ... and by key (docs/SPEC.md "Property Changes")
    EXAMPLES.put("set-property-by-key", encoding -> stageByKey(encoding, a -> { },
        m -> m.updateProperties(NS, Map.of("comment", "sales")),
        ProtoCodec.SetNamespacePropertyAction.class));
    EXAMPLES.put("remove-property-by-key", encoding -> stageByKey(encoding,
        a -> a.setProperties(NS, Map.of("comment", "sales")),
        m -> m.updateProperties(NS, removal("comment")),
        ProtoCodec.RemoveNamespacePropertyAction.class));
    EXAMPLES.put("drop-table", encoding -> stage(encoding, m -> m.dropTable(T),
        ProtoCodec.DropTableAction.class));
    // Iceberg's own operations: a fast append (blind), and copy-on-write overwrites under
    // serializable isolation, as Spark sends them (validated: no data or deletes added in scope)
    EXAMPLES.put("append", encoding -> committed(encoding,
        table -> table.newFastAppend().appendFile(file("r", "books")).commit()));
    EXAMPLES.put("overwrite", encoding -> committed(encoding,
        table -> overwrite(table, Expressions.equal("category", "books"), "books")));
    EXAMPLES.put("range-overwrite", encoding -> committed(encoding,
        table -> overwrite(table, Expressions.greaterThanOrEqual("category", "m"), "poetry")));
    // A rewrite of main's two files (one in books, one in music) into two new ones, validated
    // from the snapshot it read: no delete files added for the files it removes
    EXAMPLES.put("rewrite", encoding -> committed(encoding, table -> table.newRewrite()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .deleteFile(file("f1", "books")).deleteFile(file("f2", "music"))
        .addFile(file("c1", "books")).addFile(file("c2", "music"))
        .commit()));
    // A serializable catalog transaction: it scans ns.s and appends to ns.t
    EXAMPLES.put("transaction", ManualFixtures::transaction);
    // Changes to the table's head, each as Iceberg commits it: a column added, a sort order, a
    // tag on main's head, and an expiry of the table's first snapshot
    EXAMPLES.put("add-column", encoding -> committed(encoding,
        table -> table.updateSchema().addColumn("price", Types.LongType.get()).commit()));
    EXAMPLES.put("sort-order", encoding -> committed(encoding,
        table -> table.replaceSortOrder().asc("id").commit()));
    EXAMPLES.put("tag", encoding -> committed(encoding,
        table -> table.manageSnapshots()
            .createTag("v1", table.currentSnapshot().snapshotId()).commit()));
    EXAMPLES.put("expire", encoding -> committed(encoding,
        table -> table.expireSnapshots()
            .expireSnapshotId(table.currentSnapshot().parentId())
            .cleanExpiredFiles(false)
            .commit()));
  }

  /**
   * The record of a serializable catalog transaction on {@link #transactionSetup}'s tables that
   * scans {@code ns.s} and appends a file in {@code books} to {@code ns.t}'s main, staged as
   * {@link #committed} stages an operation's.
   */
  private static Staged transaction(String encoding) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog a = transactionSetup(io, encoding);
    byte[] read = io.bytes(CATALOG);
    int before = CatalogTestSupport.decodeRecords(read).size();
    CatalogTransaction txn = a.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
    try (CloseableIterable<?> tasks = txn.asCatalog().loadTable(S).newScan().planFiles()) {
      tasks.forEach(task -> { });
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    txn.asCatalog().loadTable(T).newFastAppend().appendFile(file("r", "books")).commit();
    txn.commitTransaction();
    List<ProtoCodec.Transaction> records = CatalogTestSupport.decodeRecords(io.bytes(CATALOG));
    if (records.size() != before + 1) {
      throw new IllegalStateException("The transaction appended " + (records.size() - before)
          + " records, not one");
    }
    io.seed(CATALOG, read);
    return new Staged(io, records.get(before).actions());
  }

  private static void overwrite(Table table, Expression filter, String category) {
    table.newOverwrite()
        .overwriteByRowFilter(filter)
        .addFile(file("r", category))
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .conflictDetectionFilter(filter)
        .validateNoConflictingData()
        .validateNoConflictingDeletes()
        .commit();
  }

  private static Staged stage(String encoding, Consumer<CatalogMutation> change,
      Class<? extends ProtoCodec.Action> kind) {
    return stage(encoding, a -> { }, change, kind);
  }

  /** A record staged by {@code change} on {@link #tableSetup}, after {@code before} commits. */
  private static Staged stage(String encoding, Consumer<LogCatalog> before,
      Consumer<CatalogMutation> change, Class<? extends ProtoCodec.Action> kind) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog a = tableSetup(io, encoding);
    before.accept(a);
    CatalogMutation mutation = new CatalogMutation(a.log().read());
    change.accept(mutation);
    return new Staged(io, only(mutation.intention().actions(), kind));
  }

  /**
   * {@link #stage(String, Consumer, Consumer, Class)} by a writer that changes properties by key
   * ({@code fileio.catalog.property.merge}).
   */
  private static Staged stageByKey(String encoding, Consumer<LogCatalog> before,
      Consumer<CatalogMutation> change, Class<? extends ProtoCodec.Action> kind) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog a = tableSetup(io, encoding);
    before.accept(a);
    CatalogMutation mutation =
        new CatalogMutation(a.log().read(), CatalogMutation.CreateCondition.NAME, true);
    change.accept(mutation);
    return new Staged(io, only(mutation.intention().actions(), kind));
  }

  /** A change of a namespace's properties that removes {@code key}: its value null. */
  private static Map<String, String> removal(String key) {
    Map<String, String> removal = new HashMap<>();
    removal.put(key, null);
    return removal;
  }

  /**
   * The record an Iceberg operation commits on {@link #tableSetup}'s table: committed, taken from
   * the catalog object, and the object put back as it was before, so the record is staged on the
   * version its writer read and another writer's change can land first.
   */
  private static Staged committed(String encoding, Consumer<Table> operation) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog a = tableSetup(io, encoding);
    byte[] read = io.bytes(CATALOG);
    int before = CatalogTestSupport.decodeRecords(read).size();
    operation.accept(a.loadTable(T));
    List<ProtoCodec.Transaction> records = CatalogTestSupport.decodeRecords(io.bytes(CATALOG));
    if (records.size() != before + 1) {
      throw new IllegalStateException("The operation appended " + (records.size() - before)
          + " records, not one");
    }
    io.seed(CATALOG, read);
    return new Staged(io, only(records.get(before).actions(),
        ProtoCodec.UpdateTableInlineAction.class));
  }

  /**
   * Registers the record {@code change} stages on {@link #tableSetup} under each create condition,
   * as {@code <name>-by-name} and {@code <name>-by-version}, which {@code judge <name>} compares.
   */
  private static void byCondition(String name, Consumer<CatalogMutation> change,
      Class<? extends ProtoCodec.Action> kind) {
    byCondition(name, a -> { }, change, kind);
  }

  /** {@link #byCondition}, staged after {@code before} commits on {@link #tableSetup}. */
  private static void byCondition(String name, Consumer<LogCatalog> before,
      Consumer<CatalogMutation> change, Class<? extends ProtoCodec.Action> kind) {
    EXAMPLES.put(name + "-by-name",
        encoding -> stage(encoding, before, CatalogMutation.CreateCondition.NAME, change, kind));
    EXAMPLES.put(name + "-by-version", encoding ->
        stage(encoding, before, CatalogMutation.CreateCondition.NAMESPACE, change, kind));
  }

  /**
   * A record staged by {@code change} on {@link #tableSetup}, after {@code before} commits, under
   * create condition {@code condition}.
   */
  private static Staged stage(String encoding, Consumer<LogCatalog> before,
      CatalogMutation.CreateCondition condition, Consumer<CatalogMutation> change,
      Class<? extends ProtoCodec.Action> kind) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog a = tableSetup(io, encoding);
    before.accept(a);
    Replica<CatalogState> read = a.log().read();
    CatalogMutation mutation = new CatalogMutation(read, condition);
    change.accept(mutation);
    return new Staged(io, only(mutation.intention().actions(), kind));
  }

  /**
   * The inline metadata an inline writer sends for a new {@link #U}, in the catalog's default codec
   * (structural): Iceberg's new table, with a fixed uuid and creation time so its bytes repeat.
   */
  private static byte[] newTableMetadata() {
    return newTableMetadata("mem:///w/ns/u");
  }

  /** {@link #newTableMetadata()} of a table at {@code location}. */
  private static byte[] newTableMetadata(String location) {
    TableMetadata created = TableMetadata.newTableMetadata(SCHEMA, SPEC, location, Map.of());
    String json = TableMetadataParser.toJson(created)
        .replace(created.uuid(), "6d1c2b8e-4f3a-4c1e-9b7d-2a5e8f0c3d41")
        .replace(Long.toString(created.lastUpdatedMillis()), Long.toString(DELTA_MILLIS));
    return InlineMetadataCodecs.STRUCTURAL.encode(TableMetadataParser.fromJson(json));
  }

  /**
   * The actions of the first record a writer that creates the catalog writes, at the default
   * encoding and paging ({@link CatalogLog#bootstrap}): SetConflictEncoding, then SetSnapshotPaging.
   */
  private static List<ProtoCodec.Action> firstRecord() {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    CatalogTestSupport.log(io, CATALOG).bootstrap(
        ConflictEncodings.defaults(LogCatalogProperties.DEFAULT_CONFLICT_ENCODING),
        LogCatalogProperties.DEFAULT_SNAPSHOT_BLOCK, LogCatalogProperties.DEFAULT_SNAPSHOT_WINDOW);
    List<ProtoCodec.Transaction> records = CatalogTestSupport.decodeRecords(io.bytes(CATALOG));
    if (records.size() != 1 || records.get(0).actions().size() != 2) {
      throw new IllegalStateException("A first record of two actions, not " + records);
    }
    return records.get(0).actions();
  }

  /**
   * The metadata of view {@code view}, inline as an inline writer sends it (Iceberg's view JSON,
   * gzipped): one version of {@code sql} over {@link #SCHEMA}, made at a fixed time with a fixed
   * uuid so its bytes repeat, with {@code properties}.
   */
  private static CatalogState.ViewMetadataRef viewMetadata(
      TableIdentifier view, String sql, Map<String, String> properties) {
    return InlineViewMetadata.encode(ViewMetadata.builder()
        .assignUUID(VIEW_UUID)
        .setLocation("mem:///w/" + view.namespace() + "/" + view.name())
        .setProperties(properties)
        .setCurrentVersion(ImmutableViewVersion.builder()
            .versionId(1)
            .schemaId(SCHEMA.schemaId())
            .timestampMillis(DELTA_MILLIS)
            .defaultNamespace(NS)
            .addRepresentations(
                ImmutableSQLViewRepresentation.builder().dialect("spark").sql(sql).build())
            .build(), SCHEMA)
        .build());
  }

  /** Creates view {@link #W}, inline, through {@code a}'s log: the view examples' setup. */
  private static void viewSetup(LogCatalog a) {
    new CatalogMutation(a.log().read())
        .createView(W, viewMetadata(W, "select id from ns.t", Map.of()))
        .commit(a.log());
  }

  private static ProtoCodec.Action only(
      List<ProtoCodec.Action> actions, Class<? extends ProtoCodec.Action> kind) {
    if (actions.size() != 1 || !kind.isInstance(actions.get(0))) {
      throw new IllegalStateException("Expected one " + kind.getSimpleName() + ": " + actions);
    }
    return actions.get(0);
  }

  /** The bytes of {@code action} as catalog.proto's Action: its intention's one field 3. */
  static byte[] actionBytes(ProtoCodec.Action action) {
    byte[] intention = ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(action)));
    int[] at = {0};
    long tag = varint(intention, at);
    if (tag != ((3 << 3) | 2)) {
      throw new IllegalStateException("An intention starts with its actions");
    }
    int length = (int) varint(intention, at);
    byte[] bytes = new byte[length];
    System.arraycopy(intention, at[0], bytes, 0, length);
    return bytes;
  }

  // ============================================================
  // The example catalog: its checkpoint, a sealed block's page, a bring-back
  // ============================================================

  /** The pointer table of the example catalog ({@link #exampleCatalog}). */
  private static final TableIdentifier P = TableIdentifier.of("ns", "p");
  /** The metadata file {@link #P}'s create names. */
  private static final String P_LOCATION = "mem:///w/ns/p/metadata/00000-p.metadata.json";

  /**
   * The example catalog's snapshot paging: blocks of 2 sequence numbers and a window of 1, so its
   * table seals blocks within a few commits.
   */
  private static final Map<String, String> EXAMPLE_PAGING = Map.of(
      LogCatalogProperties.SNAPSHOT_BLOCK, "2", LogCatalogProperties.SNAPSHOT_WINDOW, "1");

  /** Bytes a dump starts from, and the message they are. */
  record Source(String root, byte[] bytes) {}

  /**
   * The example catalog, its state and the record a second writer of it commits: see {@link
   * #exampleCatalog}.
   */
  record ExampleCatalog(CatalogState state, byte[] bringBack, List<byte[]> records) {}

  /** Dumps of the example catalog, by name, beside the record {@link #EXAMPLES}. */
  private static final Map<String, java.util.function.Supplier<Source>> SOURCES = Map.of(
      "catalog", () -> new Source("Checkpoint",
          ProtoCodec.encodeCheckpointState(exampleCatalog().state())),
      "page", () -> new Source("SnapshotPage", examplePage(1)),
      "bring-back", () -> new Source("Action", actionBytes(only(
          ProtoCodec.decodeIntention(exampleCatalog().bringBack()).actions(),
          ProtoCodec.UpdateTableInlineAction.class))),
      "log-checkpoint", () -> new Source("LogCheckpoint", exampleLog().checkpoint()),
      "log-record", () -> new Source("LogRecord", exampleLog().records().get(0)),
      "page-out", () -> new Source("LogRecord", exampleLog().pageOut()),
      "committed-page", () -> new Source("CommittedPage", exampleLog().page()),
      "advance-horizon", () -> new Source("LogRecord", exampleLog().advanceHorizon()));

  private static ExampleCatalog exampleCatalog;

  /**
   * A catalog that holds one entity of each kind, at the manual's encoding and with blocks of 2
   * snapshots ({@link #EXAMPLE_PAGING}): namespace {@code ns} (id 1), with property {@code owner},
   * and its empty child {@code ns.old} (2); inline table {@code ns.t} (1), created with fixed
   * metadata ({@link #newTableMetadata(String)}) and then appended to five times, a file in a
   * partition each time, which seals its blocks 0 (sequence number 1) and 1 (2 and 3); pointer
   * table {@code ns.p} (2); and inline view {@code ns.w} (1). Its records are a writer's, each
   * pinned ({@link #pinned}: the commits' times and UUIDs) and replayed, so its bytes repeat. Then a
   * second writer of that catalog rolls {@code ns.t}'s main back onto the sealed snapshot of
   * sequence number 3, bringing it back: that record, pinned too.
   */
  static synchronized ExampleCatalog exampleCatalog() {
    if (exampleCatalog != null) {
      return exampleCatalog;
    }
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog a = writer(io, ManifestWindowEncoding.NAME, LocalCatalogMode.APPEND_ML,
        EXAMPLE_PAGING);
    a.createNamespace(NS, Map.of("owner", "analytics"));
    a.createNamespace(OLD);
    new CatalogMutation(a.log().read())
        .createTableInline(T, newTableMetadata("mem:///w/ns/t"),
            InlineMetadataCodecs.STRUCTURAL.tag())
        .commit(a.log());
    Table table = a.loadTable(T);
    for (int i = 0; i < 5; i++) {
      table.newFastAppend().appendFile(file("e" + i, CATEGORIES.get(i % 3))).commit();
    }
    new CatalogMutation(a.log().read()).createTable(P, P_LOCATION).commit(a.log());
    new CatalogMutation(a.log().read())
        .createView(W, viewMetadata(W, "select id from ns.t", Map.of()))
        .commit(a.log());

    org.intentlog.LogView view = org.intentlog.fileio.AtomicFileLog.decode(io.bytes(CATALOG));
    List<String> uuids = new ArrayList<>();
    List<byte[]> records = new ArrayList<>();
    for (byte[] record : view.records()) {
      records.add(pinnedRecord(record, uuids));
    }
    byte[] file =
        org.intentlog.fileio.AtomicFileLog.encode(view.checkpoint().orElse(null), records);
    CatalogState state = CatalogTestSupport.replay(file).state();

    // A second writer of the pinned catalog rolls main back onto a sealed snapshot
    InMemoryAtomicFileIO second = new InMemoryAtomicFileIO();
    second.seed(CATALOG, file);
    Table back = writer(second, ManifestWindowEncoding.NAME, LocalCatalogMode.APPEND_ML)
        .loadTable(T);
    long parent = back.currentSnapshot().parentId();
    long sealed = back.snapshot(parent).parentId();
    back.manageSnapshots().rollbackTo(sealed).commit();
    List<byte[]> after =
        org.intentlog.fileio.AtomicFileLog.decode(second.bytes(CATALOG)).records();
    byte[] rollback = pinnedRecord(after.get(after.size() - 1), uuids);
    exampleCatalog = new ExampleCatalog(
        state, org.intentlog.wire.LogEnvelope.decodeRecord(rollback).intention(), records);
    return exampleCatalog;
  }

  /** The example log's id, a UUIDv7 fixed so its bytes repeat. */
  static final UUID LOG_ID = UUID.fromString("019b7a18-c800-7a3c-9e51-6b2f0d4c8a17");

  /**
   * The example log ({@link #exampleLog}): its checkpoint, its records, a PageOut record, the page
   * that record's writer put, and a GC record.
   */
  record ExampleLog(byte[] checkpoint, List<byte[]> records, byte[] pageOut, byte[] page,
      byte[] advanceHorizon) {}

  private static ExampleLog exampleLog;

  /**
   * The example catalog's intentions ({@link #exampleCatalog}) as a log of id {@link #LOG_ID}, each
   * with a UUIDv7 of its own, a second after the one before from {@link #DELTA_MILLIS} and of
   * seeded randomness, so its bytes repeat. Its checkpoint is the replay of them, after a
   * compaction that paged out the committed set's oldest block: the PageOut record, and the page
   * its writer put. And a GC record that drops that page with the ids it holds.
   */
  static synchronized ExampleLog exampleLog() {
    if (exampleLog != null) {
      return exampleLog;
    }
    Random random = new Random(SNAPSHOT_SEED);
    List<byte[]> records = new ArrayList<>();
    for (byte[] record : exampleCatalog().records()) {
      org.intentlog.wire.LogEnvelope.Record decoded =
          org.intentlog.wire.LogEnvelope.decodeRecord(record);
      if (!decoded.isIntention()) {
        continue; // the GC its first replace wrote, by its writer's clock
      }
      UUID id = org.intentlog.wire.UuidV7.newUuidV7(
          DELTA_MILLIS + 1_000L * records.size(), random);
      records.add(org.intentlog.wire.LogEnvelope.encodeRecord(id, decoded.intention()));
    }
    org.intentlog.Replay.Result<CatalogState.Builder> replayed = org.intentlog.Replay.replay(
        CatalogStateMachine.INSTANCE, null, records, null);
    org.intentlog.CommittedSet committed = replayed.committed().build();
    org.intentlog.CommittedSet.Seal seal = committed.sealable(Long.MAX_VALUE);
    if (seal == null) {
      throw new IllegalStateException("The example log's committed set has one block");
    }
    org.intentlog.CommittedSet paged = committed.toBuilder().pageOut(seal.record()).build();
    byte[] state = ProtoCodec.encodeCheckpointState(replayed.builder().build());
    exampleLog = new ExampleLog(
        org.intentlog.wire.LogEnvelope.encodeCheckpoint(LOG_ID, paged.bytes(), state),
        records,
        org.intentlog.wire.LogEnvelope.encodePageOut(seal.record()),
        seal.page(LOG_ID),
        org.intentlog.wire.LogEnvelope.encodeAdvanceHorizon(seal.ref().top()));
    return exampleLog;
  }

  /** {@code record} (log.proto's) with its intention {@link #pinned}, by {@code uuids} so far. */
  private static byte[] pinnedRecord(byte[] record, List<String> uuids) {
    org.intentlog.wire.LogEnvelope.Record decoded =
        org.intentlog.wire.LogEnvelope.decodeRecord(record);
    if (!decoded.isIntention()) {
      return record;
    }
    byte[] intention = decoded.intention().clone();
    pin(CatalogProto.schema(), "Intention", intention, 0, intention.length, uuids);
    return org.intentlog.wire.LogEnvelope.encodeRecord(decoded.id(), intention);
  }

  /** The page of the example catalog's sealed block {@code block} of {@code ns.t}. */
  private static byte[] examplePage(long block) {
    for (Map.Entry<String, byte[]> page :
        CatalogStateMachine.INSTANCE.pages(exampleCatalog().state()).entrySet()) {
      if (SnapshotPages.parseName(page.getKey())[2] == block) {
        return page.getValue();
      }
    }
    throw new IllegalStateException("The example catalog sealed no block " + block);
  }

  // ============================================================
  // Dumps: a record's bytes, field by field
  // ============================================================

  static String dump(Path page, String example) {
    Staged staged = EXAMPLES.get(example).apply(ManifestWindowEncoding.NAME);
    byte[] bytes = pinned(actionBytes(staged.action));
    List<String[]> rows = new ArrayList<>();
    walk(CatalogProto.schema(), "Action", bytes, 0, bytes.length, 0, Integer.MAX_VALUE, rows);
    StringBuilder out = new StringBuilder(dumpText(rows)).append('\n');
    String link = page.getParent().relativize(EXPLORER).toString().replace('\\', '/');
    out.append(bytes.length).append(" bytes. [Open in the explorer](").append(link)
        .append("#build=Action:").append(hex(bytes, 0, bytes.length, "")).append(")\n");
    return out.toString();
  }

  /**
   * A dump of the {@code n}th message of type {@code messageName} (from 1, in the order its bytes
   * come) that {@code example}'s record holds, alone: offsets from its own first byte, and a link
   * that opens it in the explorer. {@code example} may also name one of the {@link #SOURCES}, and
   * {@code messageName} its root, whole. Messages nested deeper than {@code depth} are not
   * expanded.
   */
  static String dump(Path page, String example, String messageName, int n, int depth) {
    Source source = SOURCES.containsKey(example)
        ? SOURCES.get(example).get()
        : new Source("Action", pinned(actionBytes(
            EXAMPLES.get(example).apply(ManifestWindowEncoding.NAME).action)));
    byte[] bytes;
    if (messageName.equals(source.root()) && n == 1) {
      bytes = source.bytes();
    } else {
      List<int[]> found = new ArrayList<>();
      nested(CatalogProto.schema(), source.root(), source.bytes(), 0, source.bytes().length,
          messageName, found);
      if (found.size() < n) {
        throw new IllegalArgumentException("Example " + example + " holds " + found.size() + " "
            + messageName + " messages, not " + n);
      }
      bytes = Arrays.copyOfRange(source.bytes(), found.get(n - 1)[0], found.get(n - 1)[1]);
    }
    List<String[]> rows = new ArrayList<>();
    walk(CatalogProto.schema(), messageName, bytes, 0, bytes.length, 0, depth, rows);
    StringBuilder out = new StringBuilder(dumpText(rows)).append('\n');
    String link = page.getParent().relativize(EXPLORER).toString().replace('\\', '/');
    out.append(bytes.length).append(" bytes. [Open in the explorer](").append(link)
        .append("#build=").append(messageName).append(':').append(hex(bytes, 0, bytes.length, ""))
        .append(")\n");
    return out.toString();
  }

  /** The UUIDs a dump gives the commits it shows, in the order their manifests come. */
  private static final List<UUID> COMMIT_UUIDS = List.of(
      UUID.fromString("0a1b2c3d-4e5f-4a6b-8c7d-8e9fa0b1c2d3"),
      UUID.fromString("1b2c3d4e-5f6a-4b7c-8d8e-9fa0b1c2d3e4"));

  /** The {@code i}th commit's UUID: {@link #COMMIT_UUIDS}, then ones that count on from it. */
  private static UUID commitUuid(int i) {
    if (i < COMMIT_UUIDS.size()) {
      return COMMIT_UUIDS.get(i);
    }
    UUID last = COMMIT_UUIDS.get(COMMIT_UUIDS.size() - 1);
    return new UUID(last.getMostSignificantBits(),
        last.getLeastSignificantBits() + (i - COMMIT_UUIDS.size() + 1));
  }

  /**
   * {@code action}'s bytes with what Iceberg reads from the clock or draws at random as it commits,
   * other than snapshot ids ({@link #writer} seeds those), pinned in place, so a dump repeats: a
   * delta's {@code last_updated_ms} becomes {@link #DELTA_MILLIS}, each new snapshot's {@code
   * timestamp_delta_ms} 0 (its time the delta's), and each commit UUID its manifests are named
   * under one of {@link #COMMIT_UUIDS}. Each keeps its length.
   */
  static byte[] pinned(byte[] action) {
    byte[] bytes = action.clone();
    pin(CatalogProto.schema(), "Action", bytes, 0, bytes.length, new ArrayList<>());
    return bytes;
  }

  private static void pin(CatalogProto.Schema schema, String messageName, byte[] bytes,
      int start, int end, List<String> uuids) {
    CatalogProto.Message message = schema.messages.get(messageName);
    int[] at = {start};
    while (at[0] < end) {
      long tag = varint(bytes, at);
      CatalogProto.Field field = message != null ? message.field((int) (tag >>> 3)) : null;
      String name = field != null ? messageName + "." + field.name : "";
      int valueStart = at[0];
      switch ((int) (tag & 7)) {
        case 0:
          varint(bytes, at);
          if (name.equals("TableMetadataDelta.last_updated_ms")) {
            overwrite(bytes, valueStart, at[0], varintBytes(DELTA_MILLIS), name);
          } else if (name.equals("AddSnapshot.timestamp_delta_ms")) {
            overwrite(bytes, valueStart, at[0], new byte[] {0}, name);
          }
          break;
        case 1:
          at[0] += 8;
          break;
        case 5:
          at[0] += 4;
          break;
        case 2: {
          int length = (int) varint(bytes, at);
          int payload = at[0];
          at[0] += length;
          if (name.equals("ManifestFileEntry.manifest_uuid")) {
            String uuid = hex(bytes, payload, payload + length, "");
            if (!uuids.contains(uuid)) {
              uuids.add(uuid);
            }
            UUID pinned = commitUuid(uuids.indexOf(uuid));
            overwrite(bytes, payload, payload + length, ByteBuffer.allocate(16)
                .putLong(pinned.getMostSignificantBits())
                .putLong(pinned.getLeastSignificantBits()).array(), name);
          } else if (field != null && schema.messages.containsKey(field.type)) {
            pin(schema, field.type, bytes, payload, payload + length, uuids);
          }
          break;
        }
        default:
          throw new IllegalStateException("Wire type " + (tag & 7) + " at " + at[0]);
      }
    }
  }

  /** Puts {@code value} over {@code bytes} from {@code start} to {@code end}, of its length. */
  private static void overwrite(byte[] bytes, int start, int end, byte[] value, String what) {
    if (value.length != end - start) {
      throw new IllegalStateException("Cannot pin " + what + " in place: " + (end - start)
          + " bytes, " + value.length + " pinned");
    }
    System.arraycopy(value, 0, bytes, start, value.length);
  }

  private static byte[] varintBytes(long value) {
    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
    while ((value & ~0x7fL) != 0) {
      out.write((int) ((value & 0x7f) | 0x80));
      value >>>= 7;
    }
    out.write((int) value);
    return out.toByteArray();
  }

  /**
   * Adds to {@code found} the start and end of each message of type {@code target} in the message
   * {@code messageName} that {@code bytes} holds from {@code start} to {@code end}, nested at any
   * depth, in the order their bytes come.
   */
  private static void nested(CatalogProto.Schema schema, String messageName, byte[] bytes,
      int start, int end, String target, List<int[]> found) {
    CatalogProto.Message message = schema.messages.get(messageName);
    int[] at = {start};
    while (at[0] < end) {
      long tag = varint(bytes, at);
      CatalogProto.Field field = message != null ? message.field((int) (tag >>> 3)) : null;
      switch ((int) (tag & 7)) {
        case 0:
          varint(bytes, at);
          break;
        case 1:
          at[0] += 8;
          break;
        case 5:
          at[0] += 4;
          break;
        case 2: {
          int length = (int) varint(bytes, at);
          int payload = at[0];
          at[0] += length;
          if (field != null && schema.messages.containsKey(field.type)) {
            if (field.type.equals(target)) {
              found.add(new int[] {payload, payload + length});
            }
            nested(schema, field.type, bytes, payload, payload + length, target, found);
          }
          break;
        }
        default:
          throw new IllegalStateException("Wire type " + (tag & 7) + " at " + at[0]);
      }
    }
  }

  /**
   * A dump's rows as a fenced block: offset, bytes, field and value columns, the field column 34
   * wide or, where a label is longer, one past the longest.
   */
  private static String dumpText(List<String[]> rows) {
    int field = 34;
    for (String[] row : rows) {
      field = Math.max(field, width(row[2]) + 1);
    }
    String format = "%6s  %-26s %-" + field + "s %s";
    StringBuilder out = new StringBuilder("```\n");
    out.append(String.format(format, "offset", "bytes", "field", "value")).append('\n');
    for (String[] row : rows) {
      out.append(String.format(format, row[0], row[1], row[2], row[3]).stripTrailing())
          .append('\n');
    }
    return out.append("```\n").toString();
  }

  private static void walk(CatalogProto.Schema schema, String messageName, byte[] bytes,
      int start, int end, int depth, int maxDepth, List<String[]> rows) {
    CatalogProto.Message message = schema.messages.get(messageName);
    int[] at = {start};
    while (at[0] < end) {
      int rowStart = at[0];
      long tag = varint(bytes, at);
      int number = (int) (tag >>> 3);
      int wire = (int) (tag & 7);
      CatalogProto.Field field = message != null ? message.field(number) : null;
      String name = field != null ? field.name : "unknown";
      String label = "  ".repeat(depth) + (depth == 0 ? messageName + "." : "") + name
          + " = " + number;
      switch (wire) {
        case 0: {
          long value = varint(bytes, at);
          rows.add(row(rowStart, bytes, at[0], label, varintText(schema, field, value)));
          break;
        }
        case 1: {
          long value = ByteBuffer.wrap(bytes, at[0], 8)
              .order(java.nio.ByteOrder.LITTLE_ENDIAN).getLong();
          at[0] += 8;
          rows.add(row(rowStart, bytes, at[0], label, Long.toString(value)));
          break;
        }
        case 2: {
          int length = (int) varint(bytes, at);
          int payload = at[0];
          at[0] += length;
          String type = field != null ? field.type : "bytes";
          if (type.startsWith("map<")) {
            rows.add(row(rowStart, bytes, at[0], label, mapEntry(bytes, payload, payload + length)));
          } else if (field != null && packed(schema, field)) {
            rows.add(row(rowStart, bytes, at[0], label,
                packedText(schema, field, bytes, payload, payload + length)));
          } else if (schema.messages.containsKey(type) && depth < maxDepth) {
            rows.add(row(rowStart, bytes, payload, label, type + ", " + length + " bytes"));
            walk(schema, type, bytes, payload, payload + length, depth + 1, maxDepth, rows);
          } else if (schema.messages.containsKey(type)) {
            rows.add(row(rowStart, bytes, at[0], label, type + ", " + length + " bytes"));
          } else if ("string".equals(type)) {
            String text = new String(bytes, payload, length, StandardCharsets.UTF_8);
            rows.add(row(rowStart, bytes, at[0], label, "\"" + text + "\""));
          } else {
            rows.add(row(rowStart, bytes, at[0], label, length + " bytes"));
          }
          break;
        }
        case 5:
          at[0] += 4;
          rows.add(row(rowStart, bytes, at[0], label, "fixed32"));
          break;
        default:
          throw new IllegalStateException("Wire type " + wire + " at " + rowStart);
      }
    }
  }

  /** A map entry, {@code key: value}: field 1 the key, field 2 the value, each a string. */
  private static String mapEntry(byte[] bytes, int start, int end) {
    String[] kv = {"", ""};
    int[] at = {start};
    while (at[0] < end) {
      long tag = varint(bytes, at);
      int number = (int) (tag >>> 3);
      if ((tag & 7) == 2) {
        int length = (int) varint(bytes, at);
        String text = new String(bytes, at[0], length, StandardCharsets.UTF_8);
        at[0] += length;
        if (number == 1 || number == 2) {
          kv[number - 1] = "\"" + text + "\"";
        }
      } else {
        long value = varint(bytes, at);
        if (number == 1 || number == 2) {
          kv[number - 1] = Long.toString(value);
        }
      }
    }
    return kv[0] + ": " + kv[1];
  }

  private static String varintText(CatalogProto.Schema schema, CatalogProto.Field field,
      long value) {
    if (field == null) {
      return Long.toString(value);
    }
    switch (field.type) {
      case "int32":
        return Integer.toString((int) value);
      case "sint64":
      case "sint32":
        return Long.toString((value >>> 1) ^ -(value & 1));
      case "bool":
        return value != 0 ? "true" : "false";
      default:
        CatalogProto.EnumDef enumDef = schema.enums.get(field.type);
        if (enumDef != null) {
          for (Map.Entry<String, Integer> entry : enumDef.values.entrySet()) {
            if (entry.getValue() == value) {
              return entry.getKey();
            }
          }
        }
        return Long.toString(value);
    }
  }

  /**
   * The values of packed field {@code field} that {@code bytes} holds from {@code start} to {@code
   * end}, the first 8 of them, then how many there are.
   */
  private static String packedText(CatalogProto.Schema schema, CatalogProto.Field field,
      byte[] bytes, int start, int end) {
    List<String> values = new ArrayList<>();
    int[] at = {start};
    while (at[0] < end) {
      switch (field.type) {
        case "fixed64":
        case "sfixed64":
          values.add(Long.toString(ByteBuffer.wrap(bytes, at[0], 8)
              .order(java.nio.ByteOrder.LITTLE_ENDIAN).getLong()));
          at[0] += 8;
          break;
        case "fixed32":
        case "sfixed32":
          values.add(Integer.toUnsignedString(ByteBuffer.wrap(bytes, at[0], 4)
              .order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt()));
          at[0] += 4;
          break;
        default:
          values.add(varintText(schema, field, varint(bytes, at)));
      }
    }
    return values.size() <= 8
        ? String.join(", ", values)
        : String.join(", ", values.subList(0, 8)) + ", … (" + values.size() + ")";
  }

  /** A dump row: the bytes from {@code start} to {@code end}, at most 8 of them shown. */
  private static String[] row(int start, byte[] bytes, int end, String label, String value) {
    int shown = Math.min(end - start, 8);
    String hex = hex(bytes, start, start + shown, " ") + (end - start > shown ? " …" : "");
    return new String[] {Integer.toString(start), hex, label, value};
  }

  private static long varint(byte[] bytes, int[] at) {
    long value = 0;
    for (int shift = 0; ; shift += 7) {
      byte b = bytes[at[0]++];
      value |= (long) (b & 0x7f) << shift;
      if ((b & 0x80) == 0) {
        return value;
      }
    }
  }

  private static String hex(byte[] bytes, int start, int end, String separator) {
    StringBuilder out = new StringBuilder();
    for (int i = start; i < end; i++) {
      if (i > start) {
        out.append(separator);
      }
      out.append(String.format("%02x", bytes[i] & 0xff));
    }
    return out.toString();
  }

  // ============================================================
  // On the wire: the fields of a record its witness reads
  // ============================================================

  /** A field in a message's bytes: where its tag starts, its value (after any length), its end. */
  private static final class Node {
    final CatalogProto.Field field;
    final String path;
    final int start;
    final int payload;
    final int end;

    Node(CatalogProto.Field field, String path, int start, int payload, int end) {
      this.field = field;
      this.path = path;
      this.start = start;
      this.payload = payload;
      this.end = end;
    }

    int size() {
      return end - start;
    }
  }

  /** Every field of {@code bytes} as a {@code messageName}, each nested message's after it. */
  private static void nodes(CatalogProto.Schema schema, String messageName, byte[] bytes,
      int start, int end, String path, List<Node> out) {
    CatalogProto.Message message = schema.messages.get(messageName);
    int[] at = {start};
    while (at[0] < end) {
      int fieldStart = at[0];
      long tag = varint(bytes, at);
      int number = (int) (tag >>> 3);
      CatalogProto.Field field = message.field(number);
      if (field == null) {
        throw new IllegalStateException(messageName + " declares no field " + number);
      }
      int payload = at[0];
      switch ((int) (tag & 7)) {
        case 0:
          varint(bytes, at);
          break;
        case 1:
          at[0] += 8;
          break;
        case 5:
          at[0] += 4;
          break;
        case 2:
          int length = (int) varint(bytes, at);
          payload = at[0];
          at[0] += length;
          break;
        default:
          throw new IllegalStateException("Wire type " + (tag & 7) + " at " + fieldStart);
      }
      Node node = new Node(field, path + "." + field.name, fieldStart, payload, at[0]);
      out.add(node);
      if ((tag & 7) == 2 && schema.messages.containsKey(field.type)) {
        nodes(schema, field.type, bytes, payload, at[0], node.path, out);
      }
    }
  }

  /**
   * What a conflict encoding's witness reads of one action's bytes, each field with its tag (and
   * length): the version its writer read, {@code pinned}, each new snapshot's footprint, and a
   * read's refs. Everything else a witness reads of a record is its payload: the refs it moves,
   * the partitions of the manifests its snapshots wrote.
   */
  private static final class WireParts {
    final String action;
    final int bytes;
    int base;
    int pinned;
    int footprints;
    final List<String> footprintKinds = new ArrayList<>();
    int refs;
    final List<String> refNames = new ArrayList<>();
    /** Every field's path and size, and the witness fields' bytes: what must not vary. */
    final List<String> shape = new ArrayList<>();

    WireParts(Staged staged, ProtoCodec.Action action) {
      CatalogProto.Schema schema = CatalogProto.schema();
      byte[] record = actionBytes(action);
      this.bytes = record.length;
      List<Node> nodes = new ArrayList<>();
      nodes(schema, "Action", record, 0, record.length, "", nodes);
      Node top = nodes.get(0);
      int id = -1;
      for (Node node : nodes) {
        shape.add(node.path + " " + node.size());
        String field = node.path.substring(top.path.length());
        if (field.equals(".id")) {
          int[] at = {node.payload};
          id = (int) varint(record, at);
        } else if (field.equals(".version")) {
          base += node.size();
          shape.add(hex(record, node.start, node.end, ""));
        } else if (field.equals(".pinned")) {
          pinned += node.size();
          shape.add(hex(record, node.start, node.end, ""));
        } else if (field.equals(".refs")) {
          refs += node.size();
          refNames.add(new String(record, node.payload, node.end - node.payload,
              StandardCharsets.UTF_8));
          shape.add(hex(record, node.start, node.end, ""));
        } else if (node.field.name.equals("footprint")) {
          footprints += node.size();
          shape.add(hex(record, node.start, node.end, ""));
          footprintKinds.add(footprintKind(schema, nodes, node, record));
        }
      }
      this.action = top.field.type + " `" + staged.tableName(id) + "`";
    }
  }

  /** A footprint's kind, and a validated one's count of checks. */
  private static String footprintKind(CatalogProto.Schema schema, List<Node> nodes,
      Node footprint, byte[] record) {
    String kind = "`FOOTPRINT_KIND_UNSPECIFIED`";
    int checks = 0;
    for (Node node : nodes) {
      if (node.path.equals(footprint.path + ".kind")
          && node.start >= footprint.payload && node.end <= footprint.end) {
        int[] at = {node.payload};
        kind = "`" + varintText(schema, node.field, varint(record, at)) + "`";
      } else if (node.path.equals(footprint.path + ".checks")
          && node.start >= footprint.payload && node.end <= footprint.end) {
        checks++;
      }
    }
    return checks == 0 ? kind : kind + ", " + checks + (checks == 1 ? " check" : " checks");
  }

  /**
   * Each example's record, an action a row: its bytes and, of them, the fields its witness reads.
   * Each is staged under every encoding, which must write the same fields at the same sizes and
   * the same bytes in each the witness reads: the record does not depend on the encoding.
   */
  static String wire(List<String> examples) {
    List<List<String>> rows = new ArrayList<>();
    for (String example : examples) {
      List<WireParts> first = null;
      for (String encoding : LocalCatalogMode.ENCODINGS) {
        Staged staged = EXAMPLES.get(example).apply(encoding);
        List<WireParts> parts = new ArrayList<>();
        for (ProtoCodec.Action action : staged.actions) {
          parts.add(new WireParts(staged, action));
        }
        if (first == null) {
          first = parts;
          continue;
        }
        for (int i = 0; i < Math.max(first.size(), parts.size()); i++) {
          if (i >= first.size() || i >= parts.size()
              || !first.get(i).shape.equals(parts.get(i).shape)) {
            throw new IllegalStateException("`" + example + "`'s record differs under " + encoding
                + " from under " + LocalCatalogMode.ENCODINGS.get(0));
          }
        }
      }
      for (WireParts parts : first) {
        rows.add(List.of("`" + example + "`", parts.action, Integer.toString(parts.bytes),
            Integer.toString(parts.base), parts.pinned == 0 ? "" : Integer.toString(parts.pinned),
            parts.footprints == 0 ? ""
                : parts.footprints + ": " + String.join("; ", parts.footprintKinds),
            parts.refs == 0 ? ""
                : parts.refs + ": " + parts.refNames.stream().map(r -> "`" + r + "`")
                    .collect(Collectors.joining(", "))));
      }
    }
    return table("llrrrll", List.of("Record", "Action", "Bytes", "`version`", "`pinned`",
        "Footprints", "`refs`"), rows);
  }

  /** {@code example}'s first footprint, field by field, from its tag. */
  static String footprint(String example) {
    Staged staged = EXAMPLES.get(example).apply(ManifestWindowEncoding.NAME);
    CatalogProto.Schema schema = CatalogProto.schema();
    for (ProtoCodec.Action action : staged.actions) {
      byte[] record = actionBytes(action);
      List<Node> nodes = new ArrayList<>();
      nodes(schema, "Action", record, 0, record.length, "", nodes);
      for (Node node : nodes) {
        if (node.field.name.equals("footprint")) {
          byte[] bytes = java.util.Arrays.copyOfRange(record, node.start, node.end);
          List<String[]> rows = new ArrayList<>();
          walk(schema, "AddSnapshot", bytes, 0, bytes.length, 0, Integer.MAX_VALUE, rows);
          return new StringBuilder(dumpText(rows)).append('\n').append(bytes.length)
              .append(" bytes of the record's ").append(record.length).append(".\n").toString();
        }
      }
    }
    throw new IllegalArgumentException("`" + example + "` has no footprint");
  }

  // ============================================================
  // Verdicts: replay's judgment of a staged record after another writer's change
  // ============================================================

  /**
   * A change another writer lands on {@link #tableSetup}'s catalog before the staged record. One
   * that is {@code onlyNamed} is judged only where a block names it: a change of a namespace, or of
   * a table only some setups have, which a table update's every-change table leaves out.
   */
  static final class Change {
    final String text;
    final Consumer<LogCatalog> lands;
    final boolean onlyNamed;

    Change(String text, Consumer<LogCatalog> lands, boolean onlyNamed) {
      this.text = text;
      this.lands = lands;
      this.onlyNamed = onlyNamed;
    }
  }

  /** The changes by name, as a {@code judge} or {@code grid} block names them. */
  private static final Map<String, Change> CHANGES = new LinkedHashMap<>();

  private static void change(String name, String text, Consumer<LogCatalog> lands) {
    CHANGES.put(name, new Change(text, lands, false));
  }

  private static void named(String name, String text, Consumer<LogCatalog> lands) {
    CHANGES.put(name, new Change(text, lands, true));
  }

  static {
    change("nothing", "nothing", c -> { });
    change("property", "a property set", c ->
        c.loadTable(T).updateProperties().set("owner", "etl").commit());
    change("append-books", "an append to main in `books`", c ->
        c.loadTable(T).newFastAppend().appendFile(file("g", "books")).commit());
    change("append-music", "an append to main in `music`", c ->
        c.loadTable(T).newFastAppend().appendFile(file("g", "music")).commit());
    change("append-b", "an append to branch `b` in `books`", c ->
        c.loadTable(T).newFastAppend().appendFile(file("h", "books")).toBranch("b").commit());
    change("expiry", "an expiry of main's first snapshot", c -> {
      Table table = c.loadTable(T);
      long first = table.currentSnapshot().parentId();
      table.expireSnapshots().expireSnapshotId(first).cleanExpiredFiles(false).commit();
    });
    change("rollback", "main rolled back", c -> {
      Table table = c.loadTable(T);
      table.manageSnapshots().rollbackTo(table.currentSnapshot().parentId()).commit();
    });
    change("rename", "a column renamed", c ->
        c.loadTable(T).updateSchema().renameColumn("id", "key").commit());
    // On the table a catalog transaction example reads ({@link #transactionSetup})
    named("s-property", "a property of `ns.s` set", c ->
        c.loadTable(S).updateProperties().set("owner", "etl").commit());
    named("s-append", "an append to `ns.s`'s main in `music`", c ->
        c.loadTable(S).newFastAppend().appendFile(file("g", "music")).commit());
    // Of table ns.t as an entry of its namespace
    named("t-append", "an append to `ns.t`", c ->
        c.loadTable(T).newFastAppend().appendFile(file("g", "books")).commit());
    named("t-property", "a property of `ns.t` set", c ->
        c.loadTable(T).updateProperties().set("owner", "etl").commit());
    named("t-dropped", "`ns.t` dropped", c -> c.dropTable(T, false));
    named("t-renamed", "`ns.t` renamed to `ns.v`", c ->
        c.renameTable(T, TableIdentifier.of("ns", "v")));
    // Of namespace ns
    named("ns-property", "a property of `ns` set", c ->
        c.setProperties(NS, Map.of("owner", "etl")));
    named("ns-comment", "`comment` of `ns` removed", c ->
        c.removeProperties(NS, Set.of("comment")));
    named("ns-child", "`ns.other` created", c -> c.createNamespace(Namespace.of("ns", "other")));
    named("ns-table", "table `ns.u` created", c ->
        c.createTable(TableIdentifier.of("ns", "u"), SCHEMA));
    named("ns-new", "`ns.new` created", c -> c.createNamespace(Namespace.of("ns", "new")));
    named("ns-x", "table `ns.x` created", c ->
        c.createTable(TableIdentifier.of("ns", "x"), SCHEMA));
    named("ns-u-view", "view `ns.u` created", c -> c.buildView(U).withSchema(SCHEMA)
        .withDefaultNamespace(NS).withQuery("spark", "select 1").create());
    named("ns-v", "table `ns.v` created", c -> c.createTable(V, SCHEMA));
    named("ns-y", "table `ns.y` created", c -> c.createTable(Y, SCHEMA));
    // Of view ns.w ({@link #viewSetup})
    named("w-property", "a property of view `ns.w` set", c ->
        c.loadView(W).updateProperties().set("owner", "etl").commit());
    named("w-replaced", "view `ns.w` replaced", c -> c.loadView(W).replaceVersion()
        .withQuery("spark", "select category from ns.t").withSchema(SCHEMA)
        .withDefaultNamespace(NS).commit());
    named("w-dropped", "view `ns.w` dropped", c -> c.dropView(W));
    named("w-to-file", "view `ns.w` moved to a metadata file", c ->
        new CatalogMutation(c.log().read())
            .updateView(W, CatalogState.ViewMetadataRef.location("mem:///w/ns/w/00002.json"))
            .commit(c.log()));
    named("w-renamed", "view `ns.w` renamed to `ns.z`", c ->
        c.renameView(W, TableIdentifier.of("ns", "z")));
    // Of namespace ns.old
    named("old-dropped", "`ns.old` dropped", c -> c.dropNamespace(OLD));
    named("old-property", "a property of `ns.old` set", c ->
        c.setProperties(OLD, Map.of("owner", "etl")));
    named("old-child", "`ns.old.x` created", c ->
        c.createNamespace(Namespace.of("ns", "old", "x")));
    named("old-table", "table `ns.old.u` created", c ->
        c.createTable(TableIdentifier.of("ns", "old", "u"), SCHEMA));
  }

  /** What lands before a catalog's first record ({@code set-encoding}, {@code set-paging}). */
  private static final Map<String, FirstChange> FIRST_CHANGES = new LinkedHashMap<>();

  /** A change to a store with no catalog yet, which another writer makes. */
  private static final class FirstChange {
    final String text;
    final Consumer<InMemoryAtomicFileIO> lands;

    FirstChange(String text, Consumer<InMemoryAtomicFileIO> lands) {
      this.text = text;
      this.lands = lands;
    }
  }

  static {
    FIRST_CHANGES.put("nothing", new FirstChange("nothing", io -> { }));
    FIRST_CHANGES.put("first-record", new FirstChange(
        "another writer's first record: `lamport`, no paging",
        io -> CatalogTestSupport.log(io, CATALOG).bootstrap(LamportEncoding.NAME)));
    FIRST_CHANGES.put("first-record-paged", new FirstChange(
        "another writer's first record: `lamport`, paging 16/64",
        io -> CatalogTestSupport.log(io, CATALOG).bootstrap(
            ConflictEncodings.defaults(LamportEncoding.NAME), 16, 64)));
    FIRST_CHANGES.put("table-first", new FirstChange(
        "a table created, with no first record before it",
        io -> {
          CatalogLog log = CatalogTestSupport.log(io, CATALOG);
          new CatalogMutation(log.empty()).createNamespace(NS).createTable(T, T_LOCATION)
              .commit(log);
        }));
  }

  /** The examples judged on an empty catalog, by {@link #FIRST_CHANGES}. */
  private static final Set<String> FIRST_RECORDS = Set.of("set-encoding", "set-paging");

  /** Replay's verdict on a first-record example after each of {@code names}, in one column. */
  private static String judgeFirst(String example, List<String> names) {
    List<List<String>> rows = new ArrayList<>();
    for (String name : names) {
      FirstChange change = FIRST_CHANGES.get(name);
      if (change == null) {
        throw new IllegalArgumentException("No first change " + name + ": " + FIRST_CHANGES.keySet());
      }
      Staged staged = EXAMPLES.get(example).apply(ManifestWindowEncoding.NAME);
      change.lands.accept(staged.io);
      String verdict = staged.verdict();
      rows.add(List.of(change.text, verdict == null ? "✓" : "`" + verdict + "`"));
    }
    return table("ll", List.of("Lands first", "Verdict"), rows);
  }

  /** What an unnamed {@code judge namespace} block lands before a staged create in {@code ns}. */
  private static final List<String> NAMESPACE_CHANGES =
      List.of("nothing", "ns-property", "ns-child", "ns-table", "old-dropped", "ns-new");

  /**
   * Replay's verdict on {@code example} after each change another writer lands first: those
   * {@code names} names, or, unnamed, every change but those {@link Change#onlyNamed} (for {@code
   * namespace}, {@link #NAMESPACE_CHANGES}). The columns are what the verdict may depend on: for a
   * record that binds a name ({@link #byCondition}), each create condition; for a record the
   * conflict encoding judges, each encoding; for any other, judged by an entry's version, one
   * column. A column that is not an encoding's must be the same verdict under every encoding.
   */
  static String judge(String example, List<String> names) {
    if (FIRST_RECORDS.contains(example)) {
      return judgeFirst(example, names.isEmpty() ? List.copyOf(FIRST_CHANGES.keySet()) : names);
    }
    for (String name : names) {
      if (!CHANGES.containsKey(name)) {
        throw new IllegalArgumentException("No change " + name + ": " + CHANGES.keySet());
      }
    }
    List<String> changes = !names.isEmpty() ? names
        : example.equals("namespace") ? NAMESPACE_CHANGES
        : CHANGES.keySet().stream().filter(name -> !CHANGES.get(name).onlyNamed)
            .collect(Collectors.toList());
    boolean byCondition = EXAMPLES.containsKey(example + "-by-name");
    boolean byEncoding = !byCondition
        && judgedByEncoding(EXAMPLES.get(example).apply(LocalCatalogMode.ENCODINGS.get(0)));
    List<String> header = new ArrayList<>(List.of("Lands first"));
    if (byCondition) {
      header.addAll(List.of("`name`", "`namespace`"));
    } else if (byEncoding) {
      LocalCatalogMode.ENCODINGS.forEach(encoding -> header.add("`" + encoding + "`"));
    } else {
      header.add("Under every encoding");
    }
    List<List<String>> rows = new ArrayList<>();
    for (String name : changes) {
      Change change = CHANGES.get(name);
      List<String> row = new ArrayList<>(List.of(change.text));
      if (byCondition) {
        row.add(underEveryEncoding(example + "-by-name", change));
        row.add(underEveryEncoding(example + "-by-version", change));
      } else if (byEncoding) {
        for (String encoding : LocalCatalogMode.ENCODINGS) {
          row.add(verdict(example, encoding, change));
        }
      } else {
        row.add(underEveryEncoding(example, change));
      }
      rows.add(row);
    }
    return table("l".repeat(header.size()), header, rows);
  }

  /** Replay's verdict on {@code example} after a change, which must not depend on the encoding. */
  private static String underEveryEncoding(String example, Change change) {
    Map<String, String> verdicts = new LinkedHashMap<>();
    for (String encoding : LocalCatalogMode.ENCODINGS) {
      verdicts.put(encoding, verdict(example, encoding, change));
    }
    if (new java.util.HashSet<>(verdicts.values()).size() != 1) {
      throw new IllegalStateException("`" + example + "` after " + change.text
          + " depends on the encoding: " + verdicts);
    }
    return verdicts.values().iterator().next();
  }

  /** Replay's verdict, as a cell, on {@code example} under {@code encoding} after a change. */
  private static String verdict(String example, String encoding, Change change) {
    Staged staged = EXAMPLES.get(example).apply(encoding);
    change.lands.accept(staged.other(encoding));
    String verdict = staged.verdict();
    return verdict == null ? "✓" : "`" + verdict + "`";
  }

  /** Whether the catalog's conflict encoding judges an action of {@code staged}'s record. */
  private static boolean judgedByEncoding(Staged staged) {
    return staged.actions.stream().anyMatch(action -> action instanceof ProtoCodec.ReadTableAction
        || action instanceof ProtoCodec.UpdateTableInlineAction
        || action instanceof ProtoCodec.UpdateTableLocationAction);
  }

  // ============================================================
  // The conflict encodings' stamps
  // ============================================================

  /**
   * The stamps an encoding's state keeps, in the order its codec writes them, from its layout
   * ({@link ConcernStamps.Layout}) and checked against its codec.
   */
  static final class Dimensions {
    /** The kept concerns, by {@link TableChange.Concern} index, in slot order. */
    final List<Integer> concerns = new ArrayList<>();
    /** The kept kinds of change to a ref, in slot order. */
    final List<ConcernStamps.Ref> refs = new ArrayList<>();
    /** The kept kinds of change to a partition's files, in slot order. */
    final List<ConcernStamps.Partition> partitions = new ArrayList<>();
    final int refBuckets;
    final int partitionBuckets;
    private final ConcernEncoding encoding;

    Dimensions(String name) {
      Object made = ConflictEncodings.byName(name);
      if (!(made instanceof ConcernEncoding)) {
        encoding = null;
        refBuckets = 0;
        partitionBuckets = 0;
        return;
      }
      encoding = (ConcernEncoding) made;
      ConcernStamps.Layout layout = encoding.layout();
      for (int c = 0; c < TableChange.Concern.values().length; c++) {
        if (layout.keepsConcern(c)) {
          concerns.add(c);
        }
      }
      for (ConcernStamps.Ref kind : ConcernStamps.Ref.values()) {
        if (layout.keepsRef(kind)) {
          refs.add(kind);
        }
      }
      for (ConcernStamps.Partition kind : ConcernStamps.Partition.values()) {
        if (layout.keepsPartition(kind)) {
          partitions.add(kind);
        }
      }
      refBuckets = layout.refBuckets();
      partitionBuckets = layout.partitionBuckets();
      EncodingState.Codec codec = encoding.stateCodec();
      ConcernStamps all = (ConcernStamps) codec.empty();
      all.stampAll(1);
      if (total() != layout.size() || stampValues(codec.encode(all)).size() != total()) {
        throw new IllegalStateException("The manual's layout of " + name + " is not its codec's");
      }
      for (int slot = 0; slot < concerns.size(); slot++) {
        ConcernStamps one = (ConcernStamps) codec.empty();
        one.stampConcern(concerns.get(slot), 1);
        if (stampValues(codec.encode(one)).get(slot) != 1) {
          throw new IllegalStateException("The manual's concern order of " + name
              + " is not its codec's");
        }
      }
    }

    int total() {
      return concerns.size() + refs.size() * refBuckets + partitions.size() * partitionBuckets;
    }

    /** The name of stamp {@code index}. */
    String name(int index) {
      if (index < concerns.size()) {
        return encoding.concernName(concerns.get(index));
      }
      int at = index - concerns.size();
      if (at < refs.size() * refBuckets) {
        return "ref " + refs.get(at / refBuckets) + ", bucket " + at % refBuckets;
      }
      at -= refs.size() * refBuckets;
      return "partition " + partitions.get(at / partitionBuckets) + ", bucket "
          + at % partitionBuckets;
    }

    /** The bytes of its state with every stamp at most {@code bytesPerStamp} bytes long. */
    int bytes(int bytesPerStamp) {
      int payload = total() * bytesPerStamp;
      return total() == 0 ? 0 : 1 + varintSize(payload) + payload;
    }
  }

  private static int varintSize(int value) {
    int size = 1;
    while ((value >>>= 7) != 0) {
      size++;
    }
    return size;
  }

  /** The stamps of a conflict_state: one packed field 1. */
  private static List<Long> stampValues(byte[] bytes) {
    List<Long> values = new ArrayList<>();
    if (bytes.length == 0) {
      return values;
    }
    int[] at = {0};
    if (varint(bytes, at) != ((1 << 3) | 2)) {
      throw new IllegalStateException("A conflict_state not one packed field 1");
    }
    int end = (int) varint(bytes, at) + at[0];
    while (at[0] < end) {
      values.add(varint(bytes, at));
    }
    if (end != bytes.length) {
      throw new IllegalStateException("A conflict_state not one packed field 1");
    }
    return values;
  }

  static String layout() {
    List<List<String>> rows = new ArrayList<>();
    Dimensions widest = null;
    for (String encoding : LocalCatalogMode.ENCODINGS) {
      Dimensions d = new Dimensions(encoding);
      if (widest == null || d.total() > widest.total()) {
        widest = d;
      }
      rows.add(List.of("`" + encoding + "`", Integer.toString(d.total()),
          Integer.toString(d.concerns.size()),
          d.refs.isEmpty() ? "none" : d.refs.size() + " × " + d.refBuckets,
          d.partitions.isEmpty() ? "none" : d.partitions.size() + " × " + d.partitionBuckets,
          Integer.toString(d.bytes(1)), Integer.toString(d.bytes(2))));
    }
    StringBuilder out = new StringBuilder(table("lrrllrr", List.of("Encoding", "Stamps",
        "Concerns", "Ref kinds × buckets", "Partition kinds × buckets",
        "Bytes, every stamp below 128", "Bytes, below 16,384"), rows));
    String widestName = null;
    Map<Integer, List<String>> prefixes = new LinkedHashMap<>();
    List<String> own = new ArrayList<>();
    for (String encoding : LocalCatalogMode.ENCODINGS) {
      Dimensions d = new Dimensions(encoding);
      if (d.total() == widest.total()) {
        widestName = widestName == null ? encoding : widestName;
        continue;
      }
      if (d.total() == 0) {
        continue;
      }
      boolean prefix = true;
      List<String> names = new ArrayList<>();
      for (int i = 0; i < d.total(); i++) {
        prefix &= d.name(i).equals(widest.name(i));
        names.add(d.name(i));
      }
      if (prefix) {
        prefixes.computeIfAbsent(d.total(), n -> new ArrayList<>()).add("`" + encoding + "`");
      } else {
        own.add("`" + encoding + "` keeps " + d.total() + (d.total() == 1 ? " stamp" : " stamps")
            + " of its own (" + String.join(", ", names) + ")");
      }
    }
    out.append("\nThe order of the stamps, `").append(widestName).append("`'s. ")
        .append(prefixes.entrySet().stream()
            .map(e -> String.join(" and ", e.getValue())
                + (e.getValue().size() == 1 ? " keeps" : " keep") + " its first " + e.getKey())
            .collect(Collectors.joining(", ")))
        .append(own.isEmpty() ? "" : "; " + String.join("; ", own))
        .append(".\n\n```\n");
    int at = 0;
    out.append(range(at, widest.concerns.size(), "concerns: " + widest.concerns.stream()
        .map(c -> TableChange.Concern.values()[c].label).collect(Collectors.joining(", "))));
    at += widest.concerns.size();
    for (ConcernStamps.Ref kind : widest.refs) {
      out.append(range(at, widest.refBuckets, "ref " + kind + " (" + kind.label + "), buckets 0-"
          + (widest.refBuckets - 1)));
      at += widest.refBuckets;
    }
    for (ConcernStamps.Partition kind : widest.partitions) {
      out.append(range(at, widest.partitionBuckets, "partition " + kind + " (" + kind.label
          + "), buckets 0-" + (widest.partitionBuckets - 1)));
      at += widest.partitionBuckets;
    }
    out.append("```\n");
    return out.toString();
  }

  private static String range(int start, int count, String what) {
    return String.format("%3d-%-3d  %s%n", start, start + count - 1, what);
  }

  static String buckets() {
    ConcernStamps.Layout refs =
        ((ConcernEncoding) (Object) ConflictEncodings.byName(ConcernVectorEncoding.NAME)).layout();
    org.apache.iceberg.transforms.Transform<CharSequence, Integer> transform =
        org.apache.iceberg.transforms.Transforms.bucket(refs.refBuckets());
    java.util.function.Function<CharSequence, Integer> icebergBucket =
        transform.bind(Types.StringType.get());
    List<List<String>> refRows = new ArrayList<>();
    for (String ref : List.of("iceberg", "main", "b", "audit", "wap", "release-2026.11", "été")) {
      byte[] utf8 = ref.getBytes(StandardCharsets.UTF_8);
      int hash = org.apache.iceberg.util.BucketUtil.hash(ref);
      int bucket = refs.bucket(ref);
      if (bucket != (hash & Integer.MAX_VALUE) % refs.refBuckets()
          || bucket != icebergBucket.apply(ref)) {
        throw new IllegalStateException("The manual's ref bucket of " + ref + " is not the "
            + "layout's or Iceberg's bucket transform's");
      }
      refRows.add(List.of("`" + ref + "`", "`" + hex(utf8, 0, utf8.length, " ") + "`",
          Integer.toString(hash), Integer.toString(bucket)));
    }
    ConcernStamps.Layout partitions =
        ((ConcernEncoding) (Object) ConflictEncodings.byName(BlindAppendEncoding.NAME)).layout();
    int buckets = partitions.partitionBuckets();
    BucketHash hash = partitions.hash();
    List<List<String>> rows = new ArrayList<>();
    partition(rows, "unpartitioned", 0, List.of(), hash, buckets);
    partition(rows, "`category = 'books'`", 1,
        List.of(Conversions.toByteBuffer(Types.StringType.get(), "books")), hash, buckets);
    partition(rows, "`id_bucket = 7`", 2,
        List.of(Conversions.toByteBuffer(Types.IntegerType.get(), 7)), hash, buckets);
    partition(rows, "`ts_day = 2026-01-01`", 3,
        List.of(Conversions.toByteBuffer(Types.DateType.get(), 20454)), hash, buckets);
    partition(rows, "`category = 'books'`, `id_bucket = 7`", 4,
        List.of(Conversions.toByteBuffer(Types.StringType.get(), "books"),
            Conversions.toByteBuffer(Types.IntegerType.get(), 7)), hash, buckets);
    return table("llrr", List.of("Ref", "Bytes hashed (UTF-8)", "Murmur3",
        "Bucket of " + refs.refBuckets()), refRows) + "\n"
        + table("lrlrr", List.of("Partition", "Spec id", "Bytes hashed", "Murmur3",
            "Bucket of " + buckets), rows);
  }

  /**
   * A row of the partition buckets' table: the bytes the manual says are hashed (the spec id, then
   * each value's length and bytes, little-endian), checked against {@link PartitionKey}'s bucket.
   */
  private static void partition(List<List<String>> rows, String name, int specId,
      List<ByteBuffer> values, BucketHash bucketHash, int buckets) {
    java.io.ByteArrayOutputStream hashed = new java.io.ByteArrayOutputStream();
    littleEndian(hashed, specId);
    for (ByteBuffer value : values) {
      byte[] b = new byte[value.remaining()];
      value.duplicate().get(b);
      littleEndian(hashed, b.length);
      hashed.write(b, 0, b.length);
    }
    byte[] bytes = hashed.toByteArray();
    int hash = org.apache.iceberg.util.BucketUtil.hash(ByteBuffer.wrap(bytes));
    int bucket = PartitionKey.bucket(new Footprint.Partition(specId, values), bucketHash, buckets);
    if (bucket != (hash & Integer.MAX_VALUE) % buckets) {
      throw new IllegalStateException("The manual's partition hash is not PartitionKey's");
    }
    rows.add(List.of(name, Integer.toString(specId), "`" + hex(bytes, 0, bytes.length, " ") + "`",
        Integer.toString(hash), Integer.toString(bucket)));
  }

  private static void littleEndian(java.io.ByteArrayOutputStream out, int value) {
    for (int i = 0; i < 4; i++) {
      out.write((value >>> (8 * i)) & 0xff);
    }
  }

  /** The stamps of {@link #tableSetup}'s table under {@code encoding}, and their bytes. */
  static String stamps(String encoding) {
    InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    LogCatalog a = tableSetup(io, encoding);
    CatalogState state = a.log().read().state();
    int table = state.tableId(T);
    EncodingState stamps = state.toBuilder().conflictState(table);
    byte[] bytes = ConflictEncodings.byName(encoding).stateCodec().encode(stamps);
    Dimensions d = new Dimensions(encoding);
    StringBuilder out = new StringBuilder();
    out.append("`ns.t` at version ").append(state.tableVersion(table)).append(" under `")
        .append(encoding).append("`: ").append(bytes.length).append(" bytes, ")
        .append(d.total()).append(" stamps, these not 0:\n\n");
    List<List<String>> rows = new ArrayList<>();
    List<Long> values = stampValues(bytes);
    for (int index = 0; index < values.size(); index++) {
      if (values.get(index) != 0) {
        rows.add(List.of(Integer.toString(index), d.name(index),
            Long.toString(values.get(index))));
      }
    }
    return out.append(table("rlr", List.of("Stamp", "What", "Version"), rows)).toString();
  }

  // ============================================================
  // Grids: the stamps a record's witness reads, beside those that changed since it was staged
  // ============================================================

  private static final int LABEL = 18;

  /**
   * {@code example}, staged on {@link #tableSetup}'s table under {@code encoding}, judged after
   * {@code changeName} landed first: a row a kind of stamp, a column a stamp (a concern, a ref
   * bucket, a partition bucket), each marked by whether the record's witness reads it and whether
   * it moved past the version the record read; for a witness that is the version alone, one cell.
   */
  static String grid(String example, String encoding, String changeName) {
    Change change = CHANGES.get(changeName);
    if (change == null) {
      throw new IllegalArgumentException("No change " + changeName);
    }
    Staged staged = EXAMPLES.get(example).apply(encoding);
    change.lands.accept(staged.other(encoding));
    String verdict = staged.verdict();
    CatalogState.Builder landing = staged.landing();
    TableAction action = tableAction(staged.action);
    ConflictEncoding<Object> conflictEncoding = ConflictEncodings.byName(encoding);
    ReplayView view = ReplayView.of(landing, action.tableId());
    Object witness = conflictEncoding.witness(action, view);
    int base = action.baseVersion();
    StringBuilder out = new StringBuilder();
    out.append("`").append(example).append("` under `").append(encoding).append("`, after ")
        .append(change.text).append(": the record read `ns.t` at version ").append(base)
        .append(" and lands on version ").append(view.version()).append(".\n\n```\n");
    if (!(witness instanceof ConcernEncoding.Witness)
        || ((ConcernEncoding.Witness) witness).whole) {
      String why = witness instanceof ConcernEncoding.Witness
          ? ((ConcernEncoding.Witness) witness).why : conflictEncoding.name();
      out.append(pad("")).append("version\n");
      out.append(pad("the table")).append(view.version() == base ? "○" : "✗")
          .append("          the witness is the version read (").append(why).append(")\n");
    } else {
      cells(out, encoding, (ConcernEncoding.Witness) witness, view,
          (ConcernStamps) landing.conflictStateOrEmpty(action.tableId()));
    }
    out.append('\n').append("○ read   ● changed since ").append(base)
        .append("   ✗ read and changed: a conflict\n");
    out.append(verdict == null ? "✓ admitted" : "✗ rejected: " + verdict).append("\n```\n");
    return out.toString();
  }

  private static void cells(StringBuilder out, String name, ConcernEncoding.Witness witness,
      ReplayView view, ConcernStamps stamps) {
    int base = witness.base;
    ConcernEncoding encoding = (ConcernEncoding) (Object) ConflictEncodings.byName(name);
    Dimensions d = new Dimensions(name);
    StringBuilder labels = new StringBuilder(pad(""));
    StringBuilder marks = new StringBuilder(pad("concerns"));
    for (int c : d.concerns) {
      String label = shortName(encoding.concernName(c));
      marks.append(" ".repeat(labels.length() - marks.length()))
          .append(mark(witness.concerns.get(c), stamps.concern(c) > base));
      labels.append(label).append(' ');
    }
    out.append(labels.toString().stripTrailing()).append('\n').append(marks).append('\n');
    if (stamps.refBuckets() > 0) {
      out.append('\n').append(header(stamps.refBuckets(), "ref bucket"));
      for (ConcernStamps.Ref kind : d.refs) {
        out.append(pad("  " + kind));
        for (int bucket = 0; bucket < stamps.refBuckets(); bucket++) {
          boolean read = witness.anyRef.contains(kind);
          for (Map.Entry<String, java.util.EnumSet<ConcernStamps.Ref>> ref
              : witness.refs.entrySet()) {
            read |= stamps.bucket(ref.getKey()) == bucket && ref.getValue().contains(kind);
          }
          out.append(mark(read, stamps.ref(kind, bucket) > base));
        }
        out.append('\n');
      }
      List<String> refs = new ArrayList<>(view.table().refs().keySet());
      refs.sort((x, y) -> x.equals("main") ? -1 : y.equals("main") ? 1 : x.compareTo(y));
      out.append(pad("")).append(refs.stream().map(ref -> ref + " " + stamps.bucket(ref))
          .collect(Collectors.joining(", "))).append('\n');
    }
    int buckets = stamps.partitionBuckets();
    if (buckets > 0) {
      out.append('\n').append(header(buckets, "partition bucket"));
      for (ConcernStamps.Partition kind : d.partitions) {
        Set<Integer> read = witness.partitions.getOrDefault(kind, Set.of());
        out.append(pad("  " + kind));
        for (int bucket = 0; bucket < buckets; bucket++) {
          out.append(mark(read.contains(bucket) || read.contains(PartitionKey.ALL),
              stamps.partition(kind, bucket) > base));
        }
        out.append('\n');
      }
      out.append(pad("")).append(CATEGORIES.stream()
          .map(category -> category + " " + PartitionKey.bucket(new Footprint.Partition(
              SPEC.specId(), List.of(Conversions.toByteBuffer(Types.StringType.get(), category))),
              stamps.layout().hash(), buckets))
          .collect(Collectors.joining(", "))).append('\n');
    }
    if (witness.kept != null) {
      boolean removed = stamps.concern(TableChange.Concern.REMOVAL.ordinal()) > base;
      String why = removed ? witness.kept.rejects(view) : null;
      out.append('\n').append(pad("kept")).append(why == null ? "○" : "✗")
          .append(why != null ? "  " + why
              : removed ? "  snapshots removed since " + base + ", not its parent nor one since"
                  : "  no snapshot removed since " + base)
          .append('\n');
    }
    if (witness.window != null) {
      String why = witness.window.rejects(view);
      out.append('\n').append(pad("window")).append(why == null ? "○" : "✗")
          .append(why == null ? "  its checks pass on the manifests written since its parent"
              : "  " + why).append('\n');
    }
  }

  /** Two header lines numbering {@code count} columns: their tens, then their units. */
  private static String header(int count, String label) {
    StringBuilder tens = new StringBuilder(pad(""));
    StringBuilder units = new StringBuilder(pad(label));
    for (int i = 0; i < count; i++) {
      tens.append(i % 10 == 0 ? Integer.toString(i / 10) : " ");
      units.append(i % 10);
    }
    return tens.toString().stripTrailing() + "\n" + units + "\n";
  }

  private static String mark(boolean read, boolean changed) {
    return read && changed ? "✗" : changed ? "●" : read ? "○" : "·";
  }

  private static String pad(String label) {
    return label + " ".repeat(Math.max(1, LABEL - label.length()));
  }

  /** A concern's name in a grid's header: a word. */
  private static String shortName(String concern) {
    switch (concern) {
      case "properties":
        return "props";
      case "partition specs":
        return "specs";
      case "sort orders":
        return "sort";
      case "the table":
        return "table";
      case "statistics":
        return "stats";
      case "snapshot removal":
        return "removal";
      case "other than properties":
        return "other";
      default:
        return concern.split(" ")[0];
    }
  }

  /** The table action an action of a table update or read is to its catalog's encoding. */
  private static TableAction tableAction(ProtoCodec.Action action) {
    if (action instanceof ProtoCodec.UpdateTableInlineAction) {
      return ((ProtoCodec.UpdateTableInlineAction) action).table();
    } else if (action instanceof ProtoCodec.ReadTableAction) {
      return ((ProtoCodec.ReadTableAction) action).table();
    }
    throw new IllegalArgumentException("No conflict encoding judges " + action);
  }
}
