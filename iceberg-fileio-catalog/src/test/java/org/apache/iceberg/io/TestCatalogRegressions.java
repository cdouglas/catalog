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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.io.InMemoryAtomicFileIO.Fault;
import org.apache.iceberg.io.InMemoryAtomicFileIO.ReadFault;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.CommittedSet;
import org.intentlog.DedupHorizonExceededException;
import org.intentlog.Replay;
import org.intentlog.Replica;
import org.intentlog.memory.InMemorySharedLog;
import org.intentlog.wire.LogEnvelope;
import org.intentlog.wire.UuidV7;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Focused regression tests for catalog-side bugs surfaced when running the
 * abstract {@code CatalogTests} / {@code CatalogTransactionTests} suites
 * against real S3 (see {@code TestS3Catalog} / {@code TestS3FileIOCatalogTransaction}).
 *
 * <p>Each {@code @Nested} group below targets one bug and covers the smallest
 * scenario that reproduces it. The local in-memory {@link CasFileIO}
 * implements only the slice of {@link SupportsAtomicOperations} needed by
 * these scenarios — including a real CAS / APPEND check — so the conflict
 * tests don't need a cloud emulator.
 */
public class TestCatalogRegressions {

  private static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.optional(2, "data", Types.StringType.get()));

  // ============================================================
  // CAS-aware in-memory FileIO
  // ============================================================

  /**
   * In-memory FileIO whose {@link #newOutputFile(InputFile)} preserves the
   * snapshot of the file at the time the InputFile was created. CAS rejects
   * the write if the live bytes have diverged from that snapshot; APPEND
   * rejects if the live length has grown beyond it.
   */
  static class CasFileIO implements SupportsAtomicOperations {
    final ConcurrentHashMap<String, byte[]> files = new ConcurrentHashMap<>();

    @Override
    public InputFile newInputFile(String location) {
      // Snapshot live bytes right now; the InputFile keeps that view for
      // subsequent CAS / APPEND comparisons.
      byte[] snapshot = files.get(location);
      return new SnapshotInputFile(location, snapshot);
    }

    @Override
    public OutputFile newOutputFile(String location) {
      return new PlainOutputFile(location);
    }

    @Override
    public void deleteFile(String location) {
      files.remove(location);
    }

    @Override
    public AtomicOutputFile newOutputFile(InputFile replace) {
      String location = replace.location();
      byte[] snapshot = ((SnapshotInputFile) replace).snapshot;
      return new SnapshotAtomicOutputFile(location, snapshot);
    }

    class SnapshotInputFile implements InputFile {
      final String location;
      final byte[] snapshot;

      SnapshotInputFile(String location, byte[] snapshot) {
        this.location = location;
        this.snapshot = snapshot;
      }

      @Override public long getLength() {
        byte[] b = snapshot;
        return b != null ? b.length : 0;
      }

      @Override public SeekableInputStream newStream() {
        byte[] b = files.get(location);
        if (b == null) {
          throw new RuntimeException("File not found: " + location);
        }
        return new InMemoryInputFile(location, b).newStream();
      }

      @Override public String location() { return location; }
      @Override public boolean exists() { return files.containsKey(location); }
    }

    class PlainOutputFile implements OutputFile {
      final String location;

      PlainOutputFile(String location) {
        this.location = location;
      }

      @Override public PositionOutputStream create() {
        return new BufferingOutputStream(location);
      }
      @Override public PositionOutputStream createOrOverwrite() { return create(); }
      @Override public String location() { return location; }
      @Override public InputFile toInputFile() { return newInputFile(location); }
    }

    class BufferingOutputStream extends PositionOutputStream {
      final String location;
      final ByteArrayOutputStream buf = new ByteArrayOutputStream();
      long pos = 0;

      BufferingOutputStream(String location) { this.location = location; }
      @Override public long getPos() { return pos; }
      @Override public void write(int b) { buf.write(b); pos++; }
      @Override public void write(byte[] b, int off, int len) { buf.write(b, off, len); pos += len; }
      @Override public void close() throws IOException {
        super.close();
        files.put(location, buf.toByteArray());
      }
    }

    class SnapshotAtomicOutputFile implements AtomicOutputFile {
      final String location;
      final byte[] snapshot;
      AtomicOutputFile.Strategy strategy;

      SnapshotAtomicOutputFile(String location, byte[] snapshot) {
        this.location = location;
        this.snapshot = snapshot;
      }

      @Override
      public CAS prepare(Supplier<InputStream> content, AtomicOutputFile.Strategy s) {
        this.strategy = s;
        return new CAS() {
          @Override public long contentLength() { return 0; }
          @Override public byte[] contentChecksumBytes() { return new byte[0]; }
          @Override public String contentHeaderString() { return ""; }
        };
      }

      @Override
      public InputFile writeAtomic(CAS cas, Supplier<InputStream> content) throws IOException {
        byte[] data = readAll(content.get());
        byte[] live = files.get(location);
        if (strategy == Strategy.CAS) {
          if (!Arrays.equals(snapshot, live)) {
            throw new SupportsAtomicOperations.CASException(
                "Live bytes differ from snapshot",
                new IOException("snapshot mismatch"));
          }
          files.put(location, data);
        } else if (strategy == Strategy.APPEND) {
          int liveLen = live != null ? live.length : 0;
          int snapLen = snapshot != null ? snapshot.length : 0;
          if (liveLen != snapLen) {
            throw new SupportsAtomicOperations.AppendException(
                "Live length differs from snapshot",
                new IOException("offset mismatch"));
          }
          byte[] merged = new byte[liveLen + data.length];
          if (live != null) {
            System.arraycopy(live, 0, merged, 0, live.length);
          }
          System.arraycopy(data, 0, merged, liveLen, data.length);
          files.put(location, merged);
        } else {
          throw new IllegalStateException("Unsupported strategy: " + strategy);
        }
        return newInputFile(location);
      }

      @Override public PositionOutputStream create() {
        return new BufferingOutputStream(location);
      }
      @Override public PositionOutputStream createOrOverwrite() { return create(); }
      @Override public String location() { return location; }
      @Override public InputFile toInputFile() { return newInputFile(location); }
    }

    private static byte[] readAll(InputStream is) throws IOException {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] buf = new byte[4096];
      int n;
      while ((n = is.read(buf)) > 0) {
        out.write(buf, 0, n);
      }
      is.close();
      return out.toByteArray();
    }
  }

  // ============================================================
  // Catalog construction helpers
  // ============================================================

  static FileIOCatalog catalog(CasFileIO io, int maxAppendCount, Map<String, String> extra) {
    String wh = "mem:///wh";
    Map<String, String> props = new HashMap<>();
    props.put(CatalogProperties.WAREHOUSE_LOCATION, wh);
    props.put(LogCatalogProperties.MAX_APPEND_COUNT, String.valueOf(maxAppendCount));
    props.putAll(extra);
    FileIOCatalog c = new FileIOCatalog("test", wh + "/catalog", io, new HashMap<>());
    c.initialize("test", props);
    return c;
  }

  static FileIOCatalog catalog(CasFileIO io) {
    return catalog(io, 0, new HashMap<>());  // CAS-only by default
  }

  // ============================================================
  // Bug 1: Mut.dropTable populates `tables.put(tableId, null)`; buildActions
  // iterated `tables` and unconditionally emitted CreateTableAction with the
  // null value as metadataLocation, NPE on writeString.
  // ============================================================

  @Nested
  class DropTableEncoding {

    @Test
    void dropTableViaCatalogPersistsAndDoesNotNpe() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io);
      cat.createNamespace(Namespace.of("db"));
      cat.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create();

      // Before fix: this NPE'd in ProtoCodec.writeString because Mut.dropTable
      // marked the table with a null value in `tables` and buildActions
      // emitted CreateTableAction with that null as metadataLocation.
      assertThat(cat.dropTable(TableIdentifier.of("db", "t"))).isTrue();

      assertThat(cat.tableExists(TableIdentifier.of("db", "t"))).isFalse();
    }

    @Test
    void droppingMissingTableReturnsFalse() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io);
      cat.createNamespace(Namespace.of("db"));
      assertThat(cat.dropTable(TableIdentifier.of("db", "ghost"))).isFalse();
    }
  }

  // ============================================================
  // Bug 2: setProperties accepts null values to mean "remove"; buildActions
  // emitted SetNamespacePropertyAction with the null value, NPE.
  // ============================================================

  @Nested
  class RemoveNamespacePropertyEncoding {

    @Test
    void removePropertiesUsesNullValuesAsRemoveMarker() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io);
      cat.createNamespace(Namespace.of("db"), Map.of("k1", "v1", "k2", "v2"));

      // Before fix: removeProperties calls setProperties with null values,
      // which buildActions encoded as SetNamespacePropertyAction(... null) and
      // NPE'd in writeString.
      assertThat(cat.removeProperties(Namespace.of("db"), java.util.Set.of("k1"))).isTrue();

      Map<String, String> live = cat.loadNamespaceMetadata(Namespace.of("db"));
      assertThat(live).doesNotContainKey("k1").containsEntry("k2", "v2");
    }
  }

  // ============================================================
  // Bug 3: createNamespace's ancestor loop was missing `!ancestor.isEmpty()`,
  // so creating a top-level namespace inserted a phantom Namespace.empty()
  // into the catalog state.
  // ============================================================

  @Nested
  class CreateNamespaceAncestorLoop {

    @Test
    void topLevelCreateDoesNotInsertEmptyNamespace() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io);
      cat.createNamespace(Namespace.of("db"));

      assertThat(cat.listNamespaces())
          .containsExactly(Namespace.of("db"))
          .noneMatch(Namespace::isEmpty);
    }

    @Test
    void multipleTopLevelCreatesAreAllPreserved() {
      // Bug 8 (id monotonicity) and Bug 3 interacted: with #3 creating phantom
      // empty namespaces, and #8 not bumping nextNamespaceId on replay, the
      // second top-level createNamespace silently overwrote the first.
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io, /* maxAppendCount */ 10, new HashMap<>());
      cat.createNamespace(Namespace.of("a"));
      cat.createNamespace(Namespace.of("b"));
      cat.createNamespace(Namespace.of("c"));

      assertThat(cat.listNamespaces())
          .containsExactlyInAnyOrder(Namespace.of("a"), Namespace.of("b"), Namespace.of("c"));
    }
  }

  // ============================================================
  // Bug 4: listNamespaces returned ALL namespaces (including the phantom
  // empty one), without filtering by parent or rejecting unknown parents.
  // ============================================================

  @Nested
  class ListNamespacesFiltering {

    @Test
    void emptyParentReturnsTopLevelOnly() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io, 10, new HashMap<>());
      cat.createNamespace(Namespace.of("a"));
      cat.createNamespace(Namespace.of("a", "child"));
      cat.createNamespace(Namespace.of("b"));

      assertThat(cat.listNamespaces())
          .containsExactlyInAnyOrder(Namespace.of("a"), Namespace.of("b"));
    }

    @Test
    void parentReturnsDirectChildrenOnly() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io, 10, new HashMap<>());
      cat.createNamespace(Namespace.of("a"));
      cat.createNamespace(Namespace.of("a", "child1"));
      cat.createNamespace(Namespace.of("a", "child2"));
      cat.createNamespace(Namespace.of("a", "child1", "grandchild"));
      cat.createNamespace(Namespace.of("b"));

      assertThat(cat.listNamespaces(Namespace.of("a")))
          .containsExactlyInAnyOrder(
              Namespace.of("a", "child1"), Namespace.of("a", "child2"));
    }

    @Test
    void missingParentThrowsNoSuchNamespace() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io);
      cat.createNamespace(Namespace.of("a"));

      assertThatThrownBy(() -> cat.listNamespaces(Namespace.of("does_not_exist")))
          .isInstanceOf(NoSuchNamespaceException.class)
          .hasMessageContaining("Namespace does not exist");
    }
  }

  // ============================================================
  // Bug 5: dropNamespace threw IllegalArgumentException for non-empty
  // namespaces; the spec wants NamespaceNotEmptyException with "is not empty".
  // ============================================================

  @Nested
  class DropNamespaceException {

    @Test
    void nonEmptyNamespaceThrowsTypedException() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io, 10, new HashMap<>());
      cat.createNamespace(Namespace.of("db"));
      cat.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create();

      assertThatThrownBy(() -> cat.dropNamespace(Namespace.of("db")))
          .isInstanceOf(NamespaceNotEmptyException.class)
          .hasMessageContaining("is not empty");
    }
  }

  // ============================================================
  // Bug 6: BaseMetastoreCatalog.properties() defaults to ImmutableMap.of();
  // FileIOCatalog never overrode it, so table-default.* / table-override.*
  // prefixes from catalog properties never reached TableBuilder.
  // ============================================================

  @Nested
  class TableDefaultsPropagation {

    @Test
    void tableDefaultPrefixReachesNewTable() {
      CasFileIO io = new CasFileIO();
      Map<String, String> props = new HashMap<>();
      props.put(CatalogProperties.TABLE_DEFAULT_PREFIX + "write.format.default", "parquet");
      FileIOCatalog cat = catalog(io, 0, props);
      cat.createNamespace(Namespace.of("db"));

      Table t = cat.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create();

      assertThat(t.properties()).containsEntry("write.format.default", "parquet");
    }

    @Test
    void tableOverridePrefixWinsOverUserProperty() {
      CasFileIO io = new CasFileIO();
      Map<String, String> props = new HashMap<>();
      props.put(CatalogProperties.TABLE_OVERRIDE_PREFIX + "owner", "platform");
      FileIOCatalog cat = catalog(io, 0, props);
      cat.createNamespace(Namespace.of("db"));

      Table t = cat.buildTable(TableIdentifier.of("db", "t"), SCHEMA)
          .withProperty("owner", "alice") // user attempts to set their own
          .create();

      // Catalog override wins.
      assertThat(t.properties()).containsEntry("owner", "platform");
    }
  }

  // ============================================================
  // Bug 8: replayed CreateNamespaceAction / CreateTableAction added entries
  // to namespaceById / tableById without bumping nextNamespaceId / nextTableId,
  // so the next commit's idManager handed out a colliding id.
  // ============================================================

  @Nested
  class IdMonotonicity {

    @Test
    void appendingTwoNamespacesPreservesBoth() {
      // The append path is exactly what failed on S3 before the monotonicity
      // fix: every createNamespace was an append (count below the CAS limit),
      // and the second create reused id=1 because the checkpoint-derived
      // nextNamespaceId had not been bumped during replay.
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io, /* maxAppendCount */ 10, new HashMap<>());
      cat.createNamespace(Namespace.of("ns1"));
      cat.createNamespace(Namespace.of("ns2"));

      assertThat(cat.listNamespaces())
          .as("both namespaces must survive the second append")
          .containsExactlyInAnyOrder(Namespace.of("ns1"), Namespace.of("ns2"));
    }

    @Test
    void appendingTwoTablesPreservesBoth() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io, 10, new HashMap<>());
      cat.createNamespace(Namespace.of("db"));
      cat.buildTable(TableIdentifier.of("db", "t1"), SCHEMA).create();
      cat.buildTable(TableIdentifier.of("db", "t2"), SCHEMA).create();

      assertThat(cat.listTables(Namespace.of("db")))
          .containsExactlyInAnyOrder(
              TableIdentifier.of("db", "t1"), TableIdentifier.of("db", "t2"));
    }
  }

  // ============================================================
  // Bug 7+9: Mut.commit's CAS-failure retry silently rewrote the file from
  // the stale `original` checkpoint and overwrote the concurrent commit;
  // and when an action's verify rejected our append, validateCommit threw a
  // generic "Conflicting concurrent transaction" instead of a typed
  // AlreadyExistsException for create-races / a "Cannot commit"
  // CommitFailedException for everything else.
  //
  // These race tests share a setup: open two FileIOCatalog instances over
  // the same {@link CasFileIO}, let the first commit, then verify the
  // second's commit fails in the right way.
  // ============================================================

  @Nested
  class ConflictDetection {

    @Test
    void casUpdateRaceSurfacesAsCommitFailedException() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog a = catalog(io); // CAS-only
      a.createNamespace(Namespace.of("db"));
      a.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create();

      // Both `a` and `b` see the same starting state; both build pending
      // updates against it. `a` commits first; `b`'s commit must fail.
      FileIOCatalog b = catalog(io);
      Table tableA = a.loadTable(TableIdentifier.of("db", "t"));
      Table tableB = b.loadTable(TableIdentifier.of("db", "t"));

      tableA.updateSchema().addColumn("ca", Types.LongType.get()).commit();

      assertThatThrownBy(
              () -> tableB.updateSchema().addColumn("cb", Types.LongType.get()).commit())
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("Cannot commit");
    }

    @Test
    void casCreateRaceSurfacesAsAlreadyExists() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog a = catalog(io);
      a.createNamespace(Namespace.of("db"));

      FileIOCatalog b = catalog(io);
      // Both have read the same catalog state (no table). `a` creates first.
      a.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create();

      assertThatThrownBy(
              () -> b.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create())
          .isInstanceOfAny(AlreadyExistsException.class, CommitFailedException.class);
      // Either way the second create must not silently overwrite the first;
      // `a`'s metadata location must still be the live one.
      Table reloaded = a.loadTable(TableIdentifier.of("db", "t"));
      assertThat(reloaded).isNotNull();
    }

    @Test
    void appendUpdateRaceSurfacesAsCommitFailedException() {
      CasFileIO io = new CasFileIO();
      // maxAppendCount=10000 so individual commits stay on the append branch.
      FileIOCatalog a = catalog(io, 10_000, new HashMap<>());
      a.createNamespace(Namespace.of("db"));
      a.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create();

      FileIOCatalog b = catalog(io, 10_000, new HashMap<>());
      Table tableA = a.loadTable(TableIdentifier.of("db", "t"));
      Table tableB = b.loadTable(TableIdentifier.of("db", "t"));

      tableA.updateSchema().addColumn("ca", Types.LongType.get()).commit();

      // Append succeeds at the storage layer (file just grows), but our
      // CreateTableUpdate's verify against the post-append state finds the
      // bumped table version and rejects the action; validateCommit must
      // surface that as a typed failure.
      assertThatThrownBy(
              () -> tableB.updateSchema().addColumn("cb", Types.LongType.get()).commit())
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("Cannot commit");
    }

    @Test
    void appendCreateRaceSurfacesAsAlreadyExists() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog a = catalog(io, 10_000, new HashMap<>());
      a.createNamespace(Namespace.of("db"));

      FileIOCatalog b = catalog(io, 10_000, new HashMap<>());
      a.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create();

      assertThatThrownBy(
              () -> b.buildTable(TableIdentifier.of("db", "t"), SCHEMA).create())
          .isInstanceOfAny(AlreadyExistsException.class, CommitFailedException.class);
    }
  }

  // ============================================================
  // Race helpers for Bug 10 / Bug 11. FileIOCatalog re-reads the catalog for
  // every namespace op, so these tests drive the catalog's log directly: both
  // writers mutate the same snapshot, then commit in sequence, as two
  // concurrent processes would.
  // ============================================================

  private static final String RACE_LOC = "mem:///wh/catalog";
  private static final int APPEND = 10_000;

  private static CatalogLog log(SupportsAtomicOperations io, int maxAppendCount) {
    return CatalogTestSupport.log(
        io, RACE_LOC, Map.of(LogCatalogProperties.MAX_APPEND_COUNT, String.valueOf(maxAppendCount)));
  }

  /** Commits {@code namespaces} and returns the snapshot both racing writers start from. */
  private static Replica<CatalogState> seed(CatalogLog log, String... namespaces) {
    CatalogMutation mut = new CatalogMutation(log.empty());
    for (String ns : namespaces) {
      mut.createNamespace(Namespace.of(ns));
    }
    mut.commit(log);
    return log.read();
  }

  /** An unpartitioned data file at mem:///data/{name}.parquet. */
  private static org.apache.iceberg.DataFile file(String name) {
    return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
        .withPath("mem:///data/" + name + ".parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  // ============================================================
  // Bug 10: buildActions bound new namespace / table ids eagerly from the
  // writer's snapshot (nextNamespaceId / nextTableId). Two writers that read
  // the same snapshot and created unrelated entities wrote records carrying
  // the same id. On the append path both records verified -- their parents
  // differed, or the parent was the then-unversioned root (Bug 11) -- and
  // replay let the second overwrite the first. Both writers were told they
  // committed.
  // ============================================================

  @Nested
  class ConcurrentCreateIds {

    @Test
    void appendCreatesInDifferentNamespacesBothSurvive() {
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "a", "b");
      TableIdentifier t1 = TableIdentifier.of("a", "t1");
      TableIdentifier t2 = TableIdentifier.of("b", "t2");

      new CatalogMutation(snap).createTable(t1, "mem:///a/t1/v1.metadata.json").commit(log);
      new CatalogMutation(snap).createTable(t2, "mem:///b/t2/v1.metadata.json").commit(log);

      Replica<CatalogState> result = log.read();
      assertThat(result.state().tables()).containsExactlyInAnyOrder(t1, t2);
      assertThat(result.state().location(t1)).isEqualTo("mem:///a/t1/v1.metadata.json");
      assertThat(result.state().location(t2)).isEqualTo("mem:///b/t2/v1.metadata.json");
      assertThat(result.state().tableId(t1)).isNotEqualTo(result.state().tableId(t2));
    }

    @Test
    void appendCreatesWithNestedReferencesBindToTheirOwnParents() {
      // Each writer creates a namespace, a child namespace, and a table in the
      // child, all in one transaction: the child and the table reference ids
      // allocated in the same transaction.
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "a", "b");
      TableIdentifier at = TableIdentifier.of("a", "p", "c", "t");
      TableIdentifier bt = TableIdentifier.of("b", "q", "c", "t");

      new CatalogMutation(snap)
          .createNamespace(Namespace.of("a", "p"))
          .createNamespace(Namespace.of("a", "p", "c"))
          .createTable(at, "mem:///a/p/c/t/v1.metadata.json")
          .commit(log);
      new CatalogMutation(snap)
          .createNamespace(Namespace.of("b", "q"))
          .createNamespace(Namespace.of("b", "q", "c"))
          .createTable(bt, "mem:///b/q/c/t/v1.metadata.json")
          .commit(log);

      Replica<CatalogState> result = log.read();
      assertThat(result.state().namespaces())
          .containsExactlyInAnyOrder(
              Namespace.of("a"), Namespace.of("a", "p"), Namespace.of("a", "p", "c"),
              Namespace.of("b"), Namespace.of("b", "q"), Namespace.of("b", "q", "c"));
      assertThat(result.state().tables()).containsExactlyInAnyOrder(at, bt);
      assertThat(result.state().location(at)).isEqualTo("mem:///a/p/c/t/v1.metadata.json");
      assertThat(result.state().location(bt)).isEqualTo("mem:///b/q/c/t/v1.metadata.json");
    }

    @ParameterizedTest(name = "maxAppendCount={0}")
    @ValueSource(ints = {0, APPEND})
    void acknowledgedCreatesAreNeverLost(int maxAppendCount) {
      // The invariant behind the tests above, for both commit paths: a writer
      // whose commit returned normally must find its create in the catalog.
      // The CAS path may reject the second writer; it must not drop the first.
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, maxAppendCount);
      Replica<CatalogState> snap = seed(log, "a", "b");
      Map<TableIdentifier, String> acknowledged = new HashMap<>();
      Map<TableIdentifier, String> creates =
          Map.of(
              TableIdentifier.of("a", "t1"), "mem:///a/t1/v1.metadata.json",
              TableIdentifier.of("b", "t2"), "mem:///b/t2/v1.metadata.json");

      for (Map.Entry<TableIdentifier, String> create : creates.entrySet()) {
        try {
          new CatalogMutation(snap).createTable(create.getKey(), create.getValue()).commit(log);
          acknowledged.put(create.getKey(), create.getValue());
        } catch (CommitFailedException e) {
          // Rejected, not acknowledged: nothing to check for this writer.
        }
      }

      Replica<CatalogState> result = log.read();
      assertThat(acknowledged).isNotEmpty();
      acknowledged.forEach(
          (ident, location) -> assertThat(result.state().location(ident)).as("%s", ident).isEqualTo(location));
    }
  }

  // ============================================================
  // Bug 11: the root namespace (id 0) had no row and so no version.
  // bumpNamespaceVersion(0) was a no-op and CreateNamespaceAction.verify
  // skipped the parent check for the root, so top-level creates never
  // conflicted -- not even two creates of the same name. The root is now an
  // ordinary namespace row that cannot be named, created, or dropped.
  // Separately, CatalogFile.Mut treated the empty namespace as existing, so a
  // table in the root passed validation and then hit an NPE in buildActions.
  // ============================================================

  @Nested
  class RootNamespace {

    @Test
    void appendCreatesUnderRootConflictOnRootVersion() {
      // Top-level creates by the namespace's version serialize on the root's
      // version, as sibling creates under any other parent do.
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "seed");
      CatalogMutation.CreateCondition byVersion = CatalogMutation.CreateCondition.NAMESPACE;

      new CatalogMutation(snap, byVersion).createNamespace(Namespace.of("x")).commit(log);
      assertThatThrownBy(() -> new CatalogMutation(snap, byVersion)
              .createNamespace(Namespace.of("y")).commit(log))
          .isInstanceOf(CommitFailedException.class);

      assertThat(log.read().state().namespaces())
          .containsExactlyInAnyOrder(Namespace.of("seed"), Namespace.of("x"));
    }

    @Test
    void appendCreatesUnderRootByNameCompose() {
      // By name, top-level creates of different names compose, as sibling
      // creates under any other parent do.
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "seed");

      new CatalogMutation(snap).createNamespace(Namespace.of("x")).commit(log);
      new CatalogMutation(snap).createNamespace(Namespace.of("y")).commit(log);

      assertThat(log.read().state().namespaces())
          .containsExactlyInAnyOrder(Namespace.of("seed"), Namespace.of("x"), Namespace.of("y"));
    }

    @Test
    void appendCreatesOfSameRootNamespaceConflict() {
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "seed");

      new CatalogMutation(snap).createNamespace(Namespace.of("x")).commit(log);
      assertThatThrownBy(() -> new CatalogMutation(snap).createNamespace(Namespace.of("x")).commit(log))
          .isInstanceOfAny(AlreadyExistsException.class, CommitFailedException.class);

      Replica<CatalogState> result = log.read();
      assertThat(result.state().namespaceById().values().stream().filter(e -> e.name.equals("x")))
          .hasSize(1);
    }

    @Test
    void droppingTopLevelNamespaceConflictsWithTopLevelCreate() {
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "a");

      new CatalogMutation(snap).dropNamespace(Namespace.of("a")).commit(log);
      assertThatThrownBy(() -> new CatalogMutation(snap).createNamespace(Namespace.of("b")).commit(log))
          .isInstanceOf(CommitFailedException.class);
    }

    @Test
    void rootVersionSurvivesCompaction() {
      // CAS-only: every commit writes a fresh checkpoint, so the root version
      // must round-trip through the checkpoint encoding.
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, 0);
      seed(log, "a");
      new CatalogMutation(log.read()).createNamespace(Namespace.of("b")).commit(log);
      new CatalogMutation(log.read()).createNamespace(Namespace.of("c")).commit(log);

      assertThat(log.read().state().namespaceVersion(CatalogState.ROOT_ID)).isEqualTo(3);
    }

    @Test
    void rootIsNotAddressableByName() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io);
      cat.createNamespace(Namespace.of("a"));

      Replica<CatalogState> file = log(io, 0).read();
      assertThat(file.state().namespaceEntry(CatalogState.ROOT_ID)).isNotNull();
      assertThat(file.state().namespaces()).containsExactly(Namespace.of("a"));
      assertThat(cat.namespaceExists(Namespace.empty())).isFalse();
      assertThat(cat.listNamespaces()).containsExactly(Namespace.of("a"));
    }

    @Test
    void replayNeverDropsOrReplacesTheRoot() {
      CatalogState.Builder builder =
          CatalogState.builder();
      int rootVersion = builder.namespaceVersion(CatalogState.ROOT_ID);

      // no writer sends either, so each fails the read
      assertThatThrownBy(
              () -> new ProtoCodec.DropNamespaceAction(CatalogState.ROOT_ID, rootVersion)
                  .verify(builder))
          .isInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasMessageContaining("a drop of the root");
      assertThatThrownBy(
              () -> new ProtoCodec.CreateNamespaceAction(CatalogState.ROOT_ID, 0, -1, "x")
                  .verify(builder))
          .isInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasMessageContaining("a create of the root");
      assertThatThrownBy(() -> builder.removeNamespace(CatalogState.ROOT_ID))
          .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void tableInRootIsRejected() {
      CasFileIO io = new CasFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "a");

      assertThatThrownBy(
              () -> new CatalogMutation(snap).createTable(TableIdentifier.of("t"), "mem:///t/v1.metadata.json"))
          .isInstanceOf(NoSuchNamespaceException.class);

      FileIOCatalog cat = catalog(io);
      assertThatThrownBy(() -> cat.buildTable(TableIdentifier.of("t"), SCHEMA))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Invalid table identifier");
    }

    @Test
    void propertiesOnRootAreRejected() {
      CasFileIO io = new CasFileIO();
      FileIOCatalog cat = catalog(io);
      cat.createNamespace(Namespace.of("a"));

      assertThatThrownBy(() -> cat.setProperties(Namespace.empty(), Map.of("k", "v")))
          .isInstanceOf(NoSuchNamespaceException.class);
    }
  }
  // ============================================================
  // Bug 12: when an append lost a race, the commit loop refreshed `current`
  // to the newer file and kept going without re-reading it. If the next
  // attempt then had to CAS (the refreshed length crossed max.append.size, or
  // a compaction had shrunk the file and the re-read count reached
  // max.append.count), tryCAS wrote a checkpoint of the writer's original
  // snapshot conditioned on the refreshed version: the CAS succeeded and
  // erased every record committed in between. The commit replaces the file past
  // the knobs only with compaction fused with it (fileio.catalog.compact.after.commit
  // false), so these run so; after the commit, such a replace follows a full file.
  // ============================================================

  @Nested
  class AppendRetry {

    /** The catalog at RACE_LOC with these knobs, compacting with the commit. */
    private CatalogLog fusedLog(InMemoryAtomicFileIO io, int maxAppendCount, long maxAppendSize) {
      return CatalogTestSupport.log(io, RACE_LOC, Map.of(
          LogCatalogProperties.MAX_APPEND_COUNT, String.valueOf(maxAppendCount),
          LogCatalogProperties.MAX_APPEND_SIZE, String.valueOf(maxAppendSize),
          LogCatalogProperties.COMPACT_AFTER_COMMIT, "false"));
    }

    @Test
    void compactionAfterLostAppendRaceKeepsTheWinner() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Replica<CatalogState> snap = seed(log(io, APPEND), "a", "b");
      // A small transaction fits under the size limit; the winner's large one
      // does not, so the loser's retry sees a file that must be compacted.
      CatalogLog log = fusedLog(io, APPEND, snap.tail().bytes() + 1_000);
      TableIdentifier winner = TableIdentifier.of("a", "t1");
      TableIdentifier loser = TableIdentifier.of("b", "t2");
      String winnerLocation = "mem:///a/t1/" + "x".repeat(4_000) + ".metadata.json";

      new CatalogMutation(snap).createTable(winner, winnerLocation).commit(log);
      try {
        new CatalogMutation(snap).createTable(loser, "mem:///b/t2/v1.metadata.json").commit(log);
      } catch (CommitFailedException e) {
        // Rejecting the loser is fine; dropping the winner is not.
      }

      assertThat(log.read().state().location(winner)).isEqualTo(winnerLocation);
    }

    @Test
    void compactionAfterRaceWithCompactionKeepsTheLog() {
      // The loser's snapshot holds a large namespace that is then dropped and
      // compacted away, so the loser's retry finds a shorter file: it re-reads
      // the record count, which forces a CAS.
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = fusedLog(io, 3, LogCatalogProperties.DEFAULT_MAX_APPEND_SIZE);
      seed(log, "a", "b");
      new CatalogMutation(log.read())
          .createNamespace(Namespace.of("big"), Map.of("k", "x".repeat(4_000)))
          .commit(log);
      Replica<CatalogState> snap = log.read();

      new CatalogMutation(log.read()).dropNamespace(Namespace.of("big")).commit(log);
      for (String ns : new String[] {"y", "z", "v"}) {
        new CatalogMutation(log.read()).createNamespace(Namespace.of("a", ns)).commit(log);
      }
      assertThat(io.conditionalWrites().get(RACE_LOC))
          .as("the drop is compacted away and two appends follow")
          .endsWith(
              AtomicOutputFile.Strategy.CAS,
              AtomicOutputFile.Strategy.APPEND,
              AtomicOutputFile.Strategy.APPEND);

      List<Namespace> expected =
          Lists.newArrayList(
              Namespace.of("a"), Namespace.of("b"),
              Namespace.of("a", "y"), Namespace.of("a", "z"), Namespace.of("a", "v"));
      try {
        new CatalogMutation(snap).createNamespace(Namespace.of("b", "w")).commit(log);
        expected.add(Namespace.of("b", "w"));
      } catch (CommitFailedException e) {
        // Rejecting the loser is fine; resurrecting "big" or dropping the
        // namespaces committed since its snapshot is not.
      }

      assertThat(log.read().state().namespaces()).containsExactlyInAnyOrderElementsOf(expected);
    }
  }

  // ============================================================
  // Bug 13: CatalogFile.Mut validated each staged operation against the
  // writer's snapshot, ignoring the transaction's own pending renames and
  // namespace drops. A transaction could rename a table and then drop, update
  // or rename it again under its old name, create a second table at the
  // rename destination, drop the namespace a table was renamed into, or
  // create, rename into, or set properties on a namespace it had dropped.
  // The commit was acknowledged with some of those changes silently lost or
  // with a table left without its namespace. Found by
  // TestMultiWriterProperties.
  // ============================================================

  @Nested
  class CompoundTransactionValidation {

    private final TableIdentifier at = TableIdentifier.of("a", "t");
    private final TableIdentifier bt = TableIdentifier.of("b", "t");

    private CatalogMutation txn() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, APPEND);
      CatalogMutation seed = new CatalogMutation(log.empty());
      seed.createNamespace(Namespace.of("a"));
      seed.createNamespace(Namespace.of("b"));
      seed.createTable(at, "mem:///a/t/v1.metadata.json");
      seed.commit(log);
      return new CatalogMutation(log.read());
    }

    @Test
    void renamedTableCannotBeDroppedUnderItsOldName() {
      CatalogMutation txn = txn();
      txn.renameTable(at, bt);
      assertThatThrownBy(() -> txn.dropTable(at)).isInstanceOf(NoSuchTableException.class);
    }

    @Test
    void renamedTableCannotBeRenamedAgainUnderItsOldName() {
      CatalogMutation txn = txn();
      txn.renameTable(at, bt);
      assertThatThrownBy(() -> txn.renameTable(at, TableIdentifier.of("b", "u")))
          .isInstanceOf(NoSuchTableException.class);
    }

    @Test
    void renamedTableCannotBeUpdatedUnderItsOldName() {
      CatalogMutation txn = txn();
      txn.renameTable(at, bt);
      assertThatThrownBy(() -> txn.updateTable(at, "mem:///a/t/v2.metadata.json"))
          .isInstanceOf(NoSuchTableException.class);
    }

    @Test
    void renameDestinationCannotBeCreated() {
      CatalogMutation txn = txn();
      txn.renameTable(at, bt);
      assertThatThrownBy(() -> txn.createTable(bt, "mem:///b/t/v1.metadata.json"))
          .isInstanceOf(AlreadyExistsException.class);
    }

    @Test
    void namespaceWithRenamedInTableCannotBeDropped() {
      CatalogMutation txn = txn();
      txn.renameTable(at, bt);
      assertThatThrownBy(() -> txn.dropNamespace(Namespace.of("b")))
          .isInstanceOf(NamespaceNotEmptyException.class);
    }

    @Test
    void droppedNamespaceCannotReceiveTables() {
      CatalogMutation txn = txn();
      txn.dropNamespace(Namespace.of("b"));
      assertThatThrownBy(() -> txn.createTable(bt, "mem:///b/t/v1.metadata.json"))
          .isInstanceOf(NoSuchNamespaceException.class);
      assertThatThrownBy(() -> txn.renameTable(at, bt))
          .isInstanceOf(NoSuchNamespaceException.class);
    }

    @Test
    void droppedNamespaceCannotTakeProperties() {
      CatalogMutation txn = txn();
      txn.dropNamespace(Namespace.of("b"));
      assertThatThrownBy(() -> txn.updateProperties(Namespace.of("b"), Map.of("k", "v")))
          .isInstanceOf(NoSuchNamespaceException.class);
    }
  }

  // ============================================================
  // Bug 14: a transaction could drop a namespace and create a child of it.
  // CatalogFile.Mut checked only ancestors missing from the snapshot for a
  // pending drop, and replay verifies every action against the state before
  // the transaction, so both actions verified. The child landed with no
  // parent; building the state threw, so the commit failed after its write
  // landed and every later read of the catalog failed. Found by
  // TestMultiWriterProperties.
  // ============================================================

  @Nested
  class DropAndReferenceInOneTransaction {

    @Test
    void droppedNamespaceCannotGainAChild() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, APPEND);
      CatalogMutation txn = new CatalogMutation(seed(log, "a", "b"));
      txn.dropNamespace(Namespace.of("b"));
      assertThatThrownBy(() -> txn.createNamespace(Namespace.of("b", "x")))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("marked for deletion");
    }

    @Test
    void replayFailsTheReadOfARecordThatDropsWhatItReferences() throws IOException {
      // Bypass the Mut: append the record it used to write.
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, APPEND);
      Replica<CatalogState> snap = seed(log, "a", "b");
      int b = snap.state().namespaceId(Namespace.of("b"));
      int version = snap.state().namespaceVersion(b);
      ProtoCodec.Transaction txn =
          new ProtoCodec.Transaction(
              UuidV7.newUuidV7(),
              List.of(
                  new ProtoCodec.DropNamespaceAction(b, version),
                  new ProtoCodec.CreateNamespaceAction(-1, b, version, "x")));
      byte[] record = ProtoCodec.encodeTransaction(txn);
      byte[] file;
      try (InputStream in = io.newInputFile(RACE_LOC).newStream()) {
        file = in.readAllBytes();
      }
      io.seed(RACE_LOC, AtomicFileLog.extend(file, record)); // appended, as an append frames it

      assertThatThrownBy(log::read)
          .hasRootCauseInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasStackTraceContaining("an action on what another of its actions drops");
    }
  }

  // ============================================================
  // Bug 15: a transaction may drop a namespace and its child; CatalogFile.Mut
  // allows it and buildActions emits the drops in HashMap order. Replay
  // removed each namespace's lookup entry by rebuilding its path, so a drop of
  // the child after its parent threw: the commit failed after its write
  // landed and every later read of the catalog failed. Removing a table whose
  // namespace was already gone failed the same way. Found by
  // TestMultiWriterProperties.
  // ============================================================

  @Nested
  class DropNamespaceAndChild {

    @Test
    void transactionDropsNamespaceAndChild() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, APPEND);
      seed(log, "a", "b");
      new CatalogMutation(log.read()).createNamespace(Namespace.of("a", "x")).commit(log);

      CatalogMutation txn = new CatalogMutation(log.read());
      txn.dropNamespace(Namespace.of("a", "x"));
      txn.dropNamespace(Namespace.of("a"));
      txn.commit(log);

      assertThat(log.read().state().namespaces()).containsExactly(Namespace.of("b"));
    }

    @ParameterizedTest(name = "parentFirst={0}")
    @ValueSource(booleans = {true, false})
    void replayAppliesTheDropsInEitherOrder(boolean parentFirst) {
      CatalogState.Builder builder =
          CatalogState.builder();
      builder.addNamespace(1, CatalogState.ROOT_ID, "a", 1);
      builder.addNamespace(2, 1, "x", 1);
      builder.addTable(1, 2, "t", 1, "mem:///a/x/t/v1.metadata.json");
      builder.rebuildNamespaceLookup();

      builder.removeTable(1);
      if (parentFirst) {
        builder.removeNamespace(1);
        builder.removeNamespace(2);
      } else {
        builder.removeNamespace(2);
        builder.removeNamespace(1);
      }

      CatalogState result = builder.build();
      assertThat(result.namespaces()).isEmpty();
      assertThat(result.tables()).isEmpty();
    }

    @Test
    void tableRemovedAfterItsNamespace() {
      CatalogState.Builder builder =
          CatalogState.builder();
      builder.addNamespace(1, CatalogState.ROOT_ID, "a", 1);
      builder.addTable(1, 1, "t", 1, "mem:///a/t/v1.metadata.json");
      builder.rebuildNamespaceLookup();

      builder.removeNamespace(1);
      builder.removeTable(1);

      assertThat(builder.build().tables()).isEmpty();
    }
  }

  // ============================================================
  // Bug 16: a transaction could create a namespace and drop it again. The
  // Mut cancelled the two, so the record carried no action and no
  // precondition that the namespace was absent, and it committed even after
  // a concurrent create of the same namespace -- although, run serially after
  // that create, its createNamespace fails. Append mode always accepted the
  // empty record; the CAS rebase made CAS mode accept it too. dropTable
  // already rejected tables the transaction created. Found by
  // TestMultiWriterProperties.
  // ============================================================

  @Nested
  class CreateThenDropNamespace {

    @Test
    void namespaceCreatedInTheTransactionCannotBeDropped() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, APPEND);
      CatalogMutation txn = new CatalogMutation(seed(log, "a"));
      txn.createNamespace(Namespace.of("a", "x"));
      assertThatThrownBy(() -> txn.dropNamespace(Namespace.of("a", "x")))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("created in this transaction");
    }
  }

  // ============================================================
  // Bug 17: a conditional write whose outcome the commit could not know -- it
  // landed but the reply was lost, or reading back what it wrote failed --
  // was reported as a definite failure: CommitFailedException from the CAS
  // path, a raw UncheckedIOException from the append path. Iceberg deletes a
  // commit's new files on either, so a commit that had landed lost the
  // files its snapshot references. The commit loop now re-reads after such a
  // failure: the record carries the transaction's id, so the commit returns
  // as committed if it landed and retries if not, and throws
  // CommitStateUnknownException when it cannot tell. Found by
  // TestMultiWriterProperties with fault injection.
  // ============================================================
  // Views (docs/VIEWS.md "Testing")
  // ============================================================

  /**
   * A catalog transaction's create or rename takes a name the same transaction frees, of a table or
   * a view, by a drop or a rename out. Its record frees the name before it takes it, and binds what
   * takes it by the namespace's version, as every action verifies on the state before the record,
   * which still holds the name (Bug 124's rule for a table's rename, for every kind). Before, the
   * commit failed as {@code AlreadyExistsException}, with nothing applied.
   */
  @Nested
  class TransactionsTakeNamesTheyFree {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");
    private final TableIdentifier v = TableIdentifier.of(ns, "v");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    private void createView(org.apache.iceberg.catalog.ViewCatalog catalog, TableIdentifier id,
        String sql) {
      catalog.buildView(id)
          .withSchema(SCHEMA)
          .withDefaultNamespace(id.namespace())
          .withQuery("spark", sql)
          .create();
    }

    private String sql(LogCatalog catalog, TableIdentifier view) {
      return catalog.loadView(view).sqlFor("spark").sql();
    }

    /**
     * A view dropped and another created of its name. (A table's create of a name its transaction
     * drops is refused as it stages, for every catalog: the fork's BaseCatalogTransaction creates
     * through the origin's table builder, which still finds the table there.)
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG", "CAS_TM", "APPEND_ML"})
    void aNameFreedIsTakenByItsOwnKind(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA);
      createView(catalog, v, "select 1");

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asViewCatalog().dropView(v)).isTrue();
      createView(txn.asViewCatalog(), v, "select 2");
      assertThat(txn.asCatalog().dropTable(t, false)).isTrue();
      assertThatThrownBy(() -> txn.asCatalog().buildTable(t, SCHEMA).create())
          .isInstanceOf(AlreadyExistsException.class);
      txn.commitTransaction();

      LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.tableExists(t)).isFalse();
      assertThat(sql(reader, v)).isEqualTo("select 2");
      assertThat(reader.loadView(v).currentVersion().versionId()).isEqualTo(1);
      mode.assertCommitPolicy(io);
    }

    /**
     * A table the transaction creates and then renames is created under its last name only: the
     * commit names no rename of it (BaseCatalogTransaction sends a created table net), so another
     * writer's table that took its first name since stays as it is, and nothing needs that name
     * free at the commit. (Round p19-r0: the fault fuzzer's model created and renamed it as
     * staged, and found the first name taken.)
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG", "CAS_TM", "APPEND_ML"})
    void aTableCreatedAndRenamedIsCreatedUnderItsLastName(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      TableIdentifier u = TableIdentifier.of(ns, "u");

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().buildTable(t, SCHEMA).withProperty("by", "txn").create();
      txn.asCatalog().renameTable(t, u);
      // another writer creates t after the transaction staged its create there
      mode.catalog(io, WAREHOUSE, "c", Map.of())
          .buildTable(t, SCHEMA).withProperty("by", "other").create();
      txn.commitTransaction();

      LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(t, u);
      assertThat(reader.loadTable(t).properties()).containsEntry("by", "other");
      assertThat(reader.loadTable(u).properties()).containsEntry("by", "txn");
      mode.assertCommitPolicy(io);
    }

    /**
     * A view dropped and a table created of its name, and a table renamed away and a view created
     * of its name; then a chain of renames across kinds, each into the name the next frees: the
     * view w to the table's name t, the table t to v.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG", "CAS_TM", "APPEND_ML"})
    void aNameFreedIsTakenByTheOtherKind(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      TableIdentifier u = TableIdentifier.of(ns, "u");
      catalog.createTable(t, SCHEMA);
      createView(catalog, v, "select 1");

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asViewCatalog().dropView(v)).isTrue();
      txn.asCatalog().buildTable(v, SCHEMA).create();
      txn.asCatalog().renameTable(t, u);
      createView(txn.asViewCatalog(), t, "select 2");
      txn.commitTransaction();

      LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(u, v);
      assertThat(reader.listViews(ns)).containsExactly(t);
      assertThat(sql(reader, t)).isEqualTo("select 2");

      // w takes t, which t frees as it takes v, which u frees
      TableIdentifier w = TableIdentifier.of(ns, "w");
      createView(catalog, w, "select 3");
      CatalogTransaction chain =
          catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(chain.asCatalog().dropTable(v, false)).isTrue();
      chain.asViewCatalog().renameView(t, v);
      chain.asViewCatalog().renameView(w, t);
      chain.commitTransaction();

      reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.listTables(ns)).containsExactly(u);
      assertThat(reader.listViews(ns)).containsExactlyInAnyOrder(t, v);
      assertThat(sql(reader, v)).isEqualTo("select 2");
      assertThat(sql(reader, t)).isEqualTo("select 3");
      mode.assertCommitPolicy(io);
    }

    /**
     * The record frees a name before what takes it, whatever order the transaction staged them
     * in, and binds what takes it by the namespace's version, under either create condition.
     */
    @ParameterizedTest
    @EnumSource(CatalogMutation.CreateCondition.class)
    void itsRecordFreesANameBeforeTakingItByTheNamespacesVersion(
        CatalogMutation.CreateCondition condition) {
      LogCatalog catalog = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      createView(catalog, v, "select 1");
      catalog.createTable(t, SCHEMA);
      CatalogMutation mutation = new CatalogMutation(catalog.log().read(), condition)
          .renameTable(t, TableIdentifier.of(ns, "u"))
          .dropView(v)
          .createTable(v, WAREHOUSE + "/ns/v/metadata/staged.metadata.json")
          .createView(t, CatalogState.ViewMetadataRef.location(WAREHOUSE + "/ns/t/v.json"));

      List<ProtoCodec.Action> actions = mutation.intention().actions();
      List<String> kinds = actions.stream().map(a -> a.getClass().getSimpleName()).toList();
      assertThat(kinds).containsExactly("DropViewAction", "RenameTableAction",
          "CreateTableAction", "CreateViewAction");
      assertThat(((ProtoCodec.CreateTableAction) actions.get(2)).byName).isFalse();
      assertThat(((ProtoCodec.CreateViewAction) actions.get(3)).byName).isFalse();
    }

    /**
     * What takes a freed name binds by the namespace's version, so a change in the namespace
     * since the transaction's read, here another writer's create of an unrelated table, fails the
     * commit as a conflict, with nothing applied: the price of the fix, where a create by name
     * would hold (CATALOG_TRANSACTIONS.md).
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG"})
    void aFreedNameIsLostToAnyChangeOfItsNamespace(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      createView(catalog, v, "select 1");
      CatalogMutation mutation = new CatalogMutation(catalog.log().read())
          .dropView(v)
          .createTable(v, WAREHOUSE + "/ns/v/metadata/staged.metadata.json");
      LogCatalog other = mode.catalog(io, WAREHOUSE, "c", Map.of());
      other.createTable(TableIdentifier.of(ns, "unrelated"), SCHEMA);

      assertThatThrownBy(() -> mutation.commit(catalog.log()))
          .isInstanceOf(CommitFailedException.class);
      LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.viewExists(v)).isTrue();
      assertThat(reader.tableExists(v)).isFalse();
    }

    /** A swap, each of two names taken by what the other frees, is refused as it was. */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS_TM"})
    void aSwapAcrossKindsIsRefused(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA);
      createView(catalog, v, "select 1");

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(t, TableIdentifier.of(ns, "x"));
      txn.asViewCatalog().renameView(v, t);
      txn.asCatalog().renameTable(TableIdentifier.of(ns, "x"), v);
      // staged as t -> v and v -> t: a swap, which neither order applies
      assertThatThrownBy(txn::commitTransaction).isInstanceOf(AlreadyExistsException.class);
      LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.listTables(ns)).containsExactly(t);
      assertThat(reader.listViews(ns)).containsExactly(v);
    }
  }

  /**
   * Views share a namespace's names with tables (V7), conflict on their version, bump the
   * namespace a drop of it names (V8), move between a file and inline as their writers do (V2,
   * V3), and leave a pointer view's file only where its drop's outcome is unknown (V9).
   */
  @Nested
  class Views {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier v = TableIdentifier.of(ns, "v");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    private org.apache.iceberg.view.View createView(LogCatalog catalog, TableIdentifier id,
        String sql, Map<String, String> properties) {
      return catalog.buildView(id)
          .withSchema(SCHEMA)
          .withDefaultNamespace(id.namespace())
          .withQuery("spark", sql)
          .withProperties(properties)
          .create();
    }

    private org.apache.iceberg.view.ViewMetadata metadata(org.apache.iceberg.view.View view) {
      return ((org.apache.iceberg.view.BaseView) view).operations().current();
    }

    /**
     * A table create staged on a read, then another writer creates a view of its name: the
     * table's record is rejected, with Iceberg's message for the kind that holds the name; and
     * the other way around.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG", "CAS_TM"})
    void aTableAndAViewOfOneNameRacingLandOne(LocalCatalogMode mode) {
      LogCatalog writer = mode.catalog(io, WAREHOUSE, "c", Map.of());
      writer.createNamespace(ns);
      LogCatalog other = mode.catalog(io, WAREHOUSE, "c", Map.of());
      CatalogMutation table = new CatalogMutation(writer.log().read())
          .createTable(v, WAREHOUSE + "/ns/v/metadata/staged.metadata.json");
      createView(other, v, "select 1", Map.of());

      assertThatThrownBy(() -> table.commit(writer.log()))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessage("View with same name already exists: ns.v");
      assertThat(writer.tableExists(v)).isFalse();
      assertThat(writer.viewExists(v)).isTrue();

      TableIdentifier t = TableIdentifier.of(ns, "t");
      CatalogMutation view = new CatalogMutation(writer.log().read())
          .createView(t, CatalogState.ViewMetadataRef.location(WAREHOUSE + "/ns/t/v.json"));
      other.createTable(t, SCHEMA);

      assertThatThrownBy(() -> view.commit(writer.log()))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessage("Table with same name already exists: ns.t");
      assertThat(writer.viewExists(t)).isFalse();
      assertThat(writer.tableExists(t)).isTrue();
      mode.assertCommitPolicy(io);
    }

    /**
     * The cross-kind create ABA: a table create rejected because a view held its name, its record
     * on a shared log, then the view dropped (its name free again), then a late copy of the
     * rejected record: it changes nothing.
     */
    @Test
    void aLateCopyOfATableCreateAfterTheViewIsDroppedChangesNothing() {
      LogCatalog writer = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
      writer.createNamespace(ns);
      CatalogMutation staged = new CatalogMutation(writer.log().read())
          .createTable(v, WAREHOUSE + "/ns/v/metadata/staged.metadata.json");
      createView(writer, v, "select 1", Map.of());
      assertThatThrownBy(() -> staged.commit(writer.log()))
          .isInstanceOf(AlreadyExistsException.class);
      InMemorySharedLog shared = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
      byte[] rejected = shared.records().get(shared.records().size() - 1);
      assertThat(writer.dropView(v)).isTrue();

      shared.append(rejected, null);

      LogCatalog reader = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.tableExists(v)).isFalse();
      assertThat(reader.viewExists(v)).isFalse();
    }

    /**
     * A namespace drop staged on a read of the empty namespace, then a view created in it: the
     * view's create bumped the namespace's version, which the drop names, so it is rejected (V8);
     * and the catalog's drop, on a fresh read, finds the namespace not empty.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG"})
    void aNamespaceDropRacingAViewCreateIsRejected(LocalCatalogMode mode) {
      LogCatalog writer = mode.catalog(io, WAREHOUSE, "c", Map.of());
      writer.createNamespace(ns);
      CatalogMutation drop = new CatalogMutation(writer.log().read()).dropNamespace(ns);
      createView(mode.catalog(io, WAREHOUSE, "c", Map.of()), v, "select 1", Map.of());

      assertThatThrownBy(() -> drop.commit(writer.log()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(writer.namespaceExists(ns)).isTrue();
      assertThatThrownBy(() -> writer.dropNamespace(ns))
          .isInstanceOf(NamespaceNotEmptyException.class);
      assertThat(writer.viewExists(v)).isTrue();
    }

    /**
     * A catalog transaction drops a namespace's tables, then the namespace, which holds a view: its
     * staging of the drop counts the namespace's views (the fork's {@code BaseCatalogTransaction})
     * and refuses it. A view created after the transaction staged the drop fails its commit, and
     * nothing applies. Found by the fault fuzzer's calibration (views-cal-views, unmutated), whose
     * model counted the view only outside a transaction; before views joined txns, only the commit
     * refused the drop.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG"})
    void aTransactionsDropOfANamespaceWithAViewFails(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      TableIdentifier t = TableIdentifier.of(ns, "t");
      catalog.createTable(t, SCHEMA);
      createView(catalog, v, "select 1", Map.of());

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(t, true)).isTrue();
      assertThatThrownBy(() -> ((org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog())
          .dropNamespace(ns)).isInstanceOf(NamespaceNotEmptyException.class);

      // a view created after the transaction staged the drop: the commit refuses it
      assertThat(catalog.dropView(v)).isTrue();
      CatalogTransaction raced =
          catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(raced.asCatalog().dropTable(t, true)).isTrue();
      assertThat(((org.apache.iceberg.catalog.SupportsNamespaces) raced.asCatalog())
          .dropNamespace(ns)).isTrue();
      createView(catalog, v, "select 2", Map.of());
      assertThatThrownBy(raced::commitTransaction)
          .isInstanceOf(NamespaceNotEmptyException.class);

      LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(reader.namespaceExists(ns)).isTrue();
      assertThat(reader.tableExists(t)).isTrue();
      assertThat(reader.viewExists(v)).isTrue();
    }

    /**
     * One view written by an inline writer and a pointer writer in turn: each commit carries the
     * whole view, in its writer's form (V2, V3), and both read every version alike.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG"})
    void aViewMovesBetweenAFileAndInlineAsItsWritersDo(LocalCatalogMode pointerMode) {
      LocalCatalogMode inlineMode = pointerMode == LocalCatalogMode.CAS ? LocalCatalogMode.CAS_TM
          : pointerMode == LocalCatalogMode.APPEND ? LocalCatalogMode.APPEND_TM
          : pointerMode == LocalCatalogMode.MEMLOG ? LocalCatalogMode.MEMLOG_TM
          : LocalCatalogMode.AZLOG_TM;
      LogCatalog inline = inlineMode.catalog(io, WAREHOUSE, "c", Map.of());
      LogCatalog pointer = pointerMode.catalog(io, WAREHOUSE, "c", Map.of());
      inline.createNamespace(ns);
      createView(inline, v, "select 1", Map.of());
      assertThat(stored(inline)).isEqualTo("inline");

      pointer.loadView(v).replaceVersion()
          .withSchema(SCHEMA).withDefaultNamespace(ns).withQuery("spark", "select 2").commit();
      assertThat(stored(inline)).isEqualTo("file");
      inline.loadView(v).updateProperties().set("k", "x").commit();
      assertThat(stored(inline)).isEqualTo("inline");
      pointer.loadView(v).replaceVersion()
          .withSchema(SCHEMA).withDefaultNamespace(ns).withQuery("spark", "select 3").commit();
      assertThat(stored(inline)).isEqualTo("file");

      for (LogCatalog reader : List.of(inline, pointer)) {
        org.apache.iceberg.view.View view = reader.loadView(v);
        assertThat(view.sqlFor("spark").sql()).isEqualTo("select 3");
        assertThat(view.currentVersion().versionId()).isEqualTo(3);
        assertThat(view.versions()).hasSize(3);
        assertThat(view.properties()).containsEntry("k", "x");
        assertThat(view.history()).hasSize(3);
      }
      assertThat(inline.log().read().state().viewVersion(1)).isEqualTo(4);
    }

    private String stored(LogCatalog catalog) {
      return catalog.log().read().state().viewEntry(v).isInline() ? "inline" : "file";
    }

    /**
     * A pointer view's metadata file is deleted once its drop has landed ({@code gc.enabled}, by
     * default), and kept when the drop's outcome is unknown: the drop may yet land, or not.
     */
    @Test
    void aPointerViewsFileGoesWithAnAcknowledgedDropOnly() {
      LogCatalog catalog = LocalCatalogMode.CAS.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      String file = metadata(createView(catalog, v, "select 1", Map.of())).metadataFileLocation();
      assertThat(io.newInputFile(file).exists()).isTrue();

      io.injectFaults((location, strategy) -> Fault.FAIL_BEFORE);
      try {
        assertThatThrownBy(() -> catalog.dropView(v))
            .isInstanceOf(CommitStateUnknownException.class);
      } finally {
        io.injectFaults((location, strategy) -> Fault.NONE);
      }
      assertThat(catalog.viewExists(v)).as("FAIL_BEFORE lands nothing").isTrue();
      assertThat(io.newInputFile(file).exists()).as("kept: the outcome was unknown").isTrue();

      assertThat(catalog.dropView(v)).isTrue();
      assertThat(io.newInputFile(file).exists()).as("deleted: the drop landed").isFalse();
    }

    /**
     * An inline view dropped with {@code gc.enabled} false is written to a file first, which
     * {@code registerView} brings back (V9); with gc enabled, nothing is written.
     */
    @Test
    void anInlineViewKeptByItsDropIsRegisteredAgain() {
      LogCatalog catalog = LocalCatalogMode.CAS_TM.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      org.apache.iceberg.view.View kept = createView(catalog, v, "select 1",
          Map.of(org.apache.iceberg.TableProperties.GC_ENABLED, "false"));
      TableIdentifier gone = TableIdentifier.of(ns, "gone");
      org.apache.iceberg.view.View collected = createView(catalog, gone, "select 2", Map.of());

      assertThat(catalog.dropView(gone)).isTrue();
      assertThat(io.listPrefix(collected.location() + "/metadata/")).isEmpty();
      assertThat(catalog.dropView(v)).isTrue();
      List<String> files = new ArrayList<>();
      io.listPrefix(kept.location() + "/metadata/").forEach(info -> files.add(info.location()));
      assertThat(files).hasSize(1);

      org.apache.iceberg.view.View registered = catalog.registerView(v, files.get(0));
      assertThat(registered.sqlFor("spark").sql()).isEqualTo("select 1");
      assertThat(registered.versions()).isEqualTo(kept.versions());
      assertThat(stored(catalog)).isEqualTo("file");
    }

    /**
     * A catalog transaction's view drop does what {@code dropView} does (VIEWS.md V9): a
     * pointer view's metadata file is deleted once the transaction lands, not before; an inline view
     * with {@code gc.enabled} false is written to a file first, which {@code registerView} brings
     * back.
     */
    @Test
    void aTransactionsViewDropTreatsItsFilesAsDropViewDoes() {
      LogCatalog pointer = LocalCatalogMode.CAS.catalog(io, WAREHOUSE, "c", Map.of());
      pointer.createNamespace(ns);
      String file = metadata(createView(pointer, v, "select 1", Map.of())).metadataFileLocation();
      CatalogTransaction txn =
          pointer.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asViewCatalog().dropView(v)).isTrue();
      assertThat(io.newInputFile(file).exists()).as("kept until the drop lands").isTrue();
      txn.commitTransaction();
      assertThat(pointer.viewExists(v)).isFalse();
      assertThat(io.newInputFile(file).exists()).as("deleted: the drop landed").isFalse();

      LogCatalog inline = LocalCatalogMode.CAS_TM.catalog(io, WAREHOUSE, "c", Map.of());
      TableIdentifier keptId = TableIdentifier.of(ns, "kept");
      org.apache.iceberg.view.View kept = createView(inline, keptId, "select 2",
          Map.of(org.apache.iceberg.TableProperties.GC_ENABLED, "false"));
      CatalogTransaction keeping =
          inline.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(keeping.asViewCatalog().dropView(keptId)).isTrue();
      keeping.commitTransaction();
      List<String> files = new ArrayList<>();
      io.listPrefix(kept.location() + "/metadata/").forEach(info -> files.add(info.location()));
      assertThat(files).hasSize(1);
      assertThat(inline.registerView(keptId, files.get(0)).sqlFor("spark").sql())
          .isEqualTo("select 2");
    }

    /**
     * Two replaces of one view staged on one read: the second is rejected at replay, whatever the
     * catalog's conflict encoding (V6), and Iceberg's replace retries it on a fresh read.
     */
    @ParameterizedTest
    @ValueSource(strings = {"lamport", "concern-vector", "manifest-window"})
    void aViewUpdateAppliesOnlyOnTheVersionItRead(String encoding) {
      LogCatalog catalog = LocalCatalogMode.MEMLOG_TM.catalog(io, WAREHOUSE, "c",
          Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding));
      catalog.createNamespace(ns);
      createView(catalog, v, "select 1", Map.of());
      Replica<CatalogState> read = catalog.log().read();
      CatalogMutation first = new CatalogMutation(read)
          .updateView(v, CatalogState.ViewMetadataRef.location(WAREHOUSE + "/ns/v/a.json"));
      CatalogMutation second = new CatalogMutation(read)
          .updateView(v, CatalogState.ViewMetadataRef.location(WAREHOUSE + "/ns/v/b.json"));
      first.commit(catalog.log());

      assertThatThrownBy(() -> second.commit(catalog.log()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(catalog.log().read().state().viewEntry(v).metadataLocation)
          .isEqualTo(WAREHOUSE + "/ns/v/a.json");
    }
  }

  // ============================================================

  @Nested
  class AmbiguousWrites {

    private void failNext(InMemoryAtomicFileIO io, Fault... faults) {
      Iterator<Fault> plan = List.of(faults).iterator();
      io.injectFaults((location, strategy) -> plan.hasNext() ? plan.next() : Fault.NONE);
    }

    @Test
    void casWhoseReplyWasLostIsCommitted() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0);
      Replica<CatalogState> snap = seed(log, "a");
      int writes = io.history().size();

      failNext(io, Fault.LOST_REPLY);
      CatalogMutation mut = new CatalogMutation(snap);
      mut.createNamespace(Namespace.of("c"));
      mut.commit(log);

      assertThat(io.history()).hasSize(writes + 1); // landed once, not written again
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }

    @Test
    void appendWhoseReplyWasLostIsCommitted() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 10_000);
      Replica<CatalogState> snap = seed(log, "a");
      int writes = io.history().size();

      failNext(io, Fault.LOST_REPLY_RUNTIME);
      CatalogMutation mut = new CatalogMutation(snap);
      mut.createNamespace(Namespace.of("c"));
      mut.commit(log);

      assertThat(io.history()).hasSize(writes + 1);
      assertThat(io.history().get(writes).strategy()).isEqualTo(AtomicOutputFile.Strategy.APPEND);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }

    @Test
    void writeThatFailedBeforeLandingIsRetried() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 10_000);
      Replica<CatalogState> snap = seed(log, "a");
      int writes = io.history().size();

      failNext(io, Fault.FAIL_BEFORE, Fault.FAIL_BEFORE);
      CatalogMutation mut = new CatalogMutation(snap);
      mut.createNamespace(Namespace.of("c"));
      mut.commit(log);

      assertThat(io.history()).hasSize(writes + 1);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }

    @Test
    void outcomeThatNeverResolvesIsCommitStateUnknown() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0);
      Replica<CatalogState> snap = seed(log, "a");
      int writes = io.history().size();

      io.injectFaults((location, strategy) -> Fault.FAIL_BEFORE);
      CatalogMutation mut = new CatalogMutation(snap);
      mut.createNamespace(Namespace.of("c"));
      // Nothing landed, but the commit cannot know that: every write might yet.
      assertThatThrownBy(() -> mut.commit(log)).isInstanceOf(CommitStateUnknownException.class);

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(io.history()).hasSize(writes);
      assertThat(log.read().state().namespaces()).doesNotContain(Namespace.of("c"));
    }
  }

  // ============================================================
  // Bug 18: a conditional write that failed its precondition was taken as
  // proof that it had not landed. A transport retry of a write that landed
  // fails its precondition too, so when the read that followed failed, a
  // commit that had landed was reported as a raw failure; and creating the
  // catalog file reported CommitFailedException. The commit loop now keeps
  // such a write unresolved until a read of the catalog rules it out, and a
  // failed read while one is unresolved is CommitStateUnknownException. Found
  // by TestMultiWriterProperties with read faults.
  // ============================================================

  @Nested
  class ConflictsThatLanded {

    /** Lands the first conditional write as a conflict; then fails reads if {@code failReads}. */
    private void landFirstAsConflict(InMemoryAtomicFileIO io, boolean failReads) {
      boolean[] landed = {false};
      io.injectFaults(
          (location, strategy) -> {
            if (landed[0]) {
              return Fault.NONE;
            }
            landed[0] = true;
            return Fault.LANDED_AS_CONFLICT;
          });
      io.injectReadFaults(location -> failReads && landed[0] ? ReadFault.FAIL : ReadFault.NONE);
    }

    private void healed(InMemoryAtomicFileIO io) {
      io.injectFaults((location, strategy) -> Fault.NONE);
      io.injectReadFaults(location -> ReadFault.NONE);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 10_000})
    void writeReportedAsConflictThatLandedIsCommitted(int maxAppendCount) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, maxAppendCount);
      Replica<CatalogState> snap = seed(log, "a");

      landFirstAsConflict(io, false);
      new CatalogMutation(snap).createNamespace(Namespace.of("c")).commit(log);

      healed(io);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 10_000})
    void unreadableCatalogAfterAConflictThatLandedIsCommitStateUnknown(int maxAppendCount) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, maxAppendCount);
      Replica<CatalogState> snap = seed(log, "a");

      landFirstAsConflict(io, true);
      assertThatThrownBy(() -> new CatalogMutation(snap).createNamespace(Namespace.of("c")).commit(log))
          .isInstanceOf(CommitStateUnknownException.class);

      healed(io);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }

    @Test
    void catalogCreationReportedAsConflictThatLandedIsCommitted() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0);

      landFirstAsConflict(io, false);
      new CatalogMutation(log.empty()).createNamespace(Namespace.of("a")).commit(log);

      healed(io);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("a"));
    }
  }

  // ============================================================
  // Bug 19: an inline-ML snapshot without manifests (a delete that matched
  // nothing) lost its manifest-list entry when a CAS rewrote the checkpoint,
  // if the table's manifest pool was empty: the checkpoint wrote and read
  // snapshot refs only alongside pool entries. The table then failed to
  // load ("sentinel manifest-list location but no pool entry"). Found by
  // TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class EmptyInlineManifestList {

    @Test
    void snapshotWithoutManifestsSurvivesCompaction() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog =
          LocalCatalogMode.COMPACT_ML.catalog(io, "mem:///warehouse", "c", Map.of());
      Namespace ns = Namespace.of("ns");
      catalog.createNamespace(ns);
      TableIdentifier id = TableIdentifier.of(ns, "t");
      Table table =
          catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
      table.newDelete().deleteFile("mem:///missing.parquet").commit();
      long snapshotId = catalog.loadTable(id).currentSnapshot().snapshotId();

      int compactions = compactions(io);
      while (compactions(io) == compactions) {
        catalog.setProperties(ns, Map.of("k", "v" + io.history().size()));
      }

      Table reloaded = catalog.loadTable(id);
      assertThat(reloaded.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
      assertThat(reloaded.currentSnapshot().allManifests(io)).isEmpty();
    }

    private int compactions(InMemoryAtomicFileIO io) {
      return (int)
          io.history().stream().filter(w -> w.strategy() == AtomicOutputFile.Strategy.CAS).count();
    }
  }

  // ============================================================
  // Bug 20: replay built an inline-ML snapshot's manifest list from its
  // AddManifest / RemoveManifest updates, copying the parent's list only when
  // the first such update arrived. SnapshotProducer stages the list as a delta
  // against the parent, so a snapshot that changes no manifests (a delete
  // that matched nothing) got an empty list, and the table lost every data
  // file. Racing writers hit it without such a delete: a delete on an empty
  // table, retried after a concurrent append, rebases onto the append and
  // changes none of its manifests. Found by TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class UnchangedInlineManifestList {

    private final Schema schema =
        new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    private final TableIdentifier id = TableIdentifier.of("ns", "t");

    private org.apache.iceberg.DataFile file(String name) {
      return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
          .withPath("mem:///data/" + name + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
    }

    private long liveFiles(Table table) throws IOException {
      try (CloseableIterable<org.apache.iceberg.FileScanTask> tasks = table.newScan().planFiles()) {
        return org.apache.iceberg.relocated.com.google.common.collect.Iterables.size(tasks);
      }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class,
        names = {"APPEND_ML", "CAS_ML", "COMPACT_ML"})
    void deleteThatMatchesNothingKeepsTheParentsManifests(LocalCatalogMode mode)
        throws IOException {
      LogCatalog catalog = mode.catalog(new InMemoryAtomicFileIO(), "mem:///w", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.createTable(id, schema);
      table.newFastAppend().appendFile(file("a")).commit();

      table.newDelete().deleteFile("mem:///data/missing.parquet").commit();

      assertThat(liveFiles(catalog.loadTable(id))).isEqualTo(1);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class,
        names = {"APPEND_ML", "CAS_ML", "COMPACT_ML"})
    void deleteRebasedOntoARacingAppendKeepsIt(LocalCatalogMode mode) throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog first = mode.catalog(io, "mem:///w", "c", Map.of());
      LogCatalog second = mode.catalog(io, "mem:///w", "c", Map.of());
      first.createNamespace(Namespace.of("ns"));
      first.createTable(id, schema);
      Table table = first.loadTable(id);

      // The append lands just before the delete's first write, which then loses the race.
      boolean[] raced = {false};
      io.injectFaults(
          (location, strategy) -> {
            if (!raced[0]) {
              raced[0] = true;
              second.loadTable(id).newFastAppend().appendFile(file("a")).commit();
            }
            return Fault.NONE;
          });
      table.newDelete().deleteFile("mem:///data/missing.parquet").commit();
      io.injectFaults((location, strategy) -> Fault.NONE);

      assertThat(liveFiles(first.loadTable(id))).isEqualTo(1);
    }

    // One commit can add a snapshot and its child; the child builds on the parent's final list.
    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class,
        names = {"APPEND_ML", "CAS_ML", "COMPACT_ML"})
    void twoAppendsInOneCatalogTransactionKeepBoth(LocalCatalogMode mode) throws IOException {
      LogCatalog catalog = mode.catalog(new InMemoryAtomicFileIO(), "mem:///w", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      catalog.createTable(id, schema).newFastAppend().appendFile(file("a")).commit();

      org.apache.iceberg.catalog.CatalogTransaction txn =
          catalog.createTransaction(
              org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(id).newFastAppend().appendFile(file("b")).commit();
      txn.asCatalog().loadTable(id).newFastAppend().appendFile(file("c")).commit();
      txn.commitTransaction();

      assertThat(liveFiles(catalog.loadTable(id))).isEqualTo(3);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class,
        names = {"APPEND_ML", "CAS_ML", "COMPACT_ML"})
    void appendAfterADeleteThatMatchesNothingInOneTransaction(LocalCatalogMode mode)
        throws IOException {
      LogCatalog catalog = mode.catalog(new InMemoryAtomicFileIO(), "mem:///w", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.createTable(id, schema);
      table.newFastAppend().appendFile(file("a")).commit();

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.newDelete().deleteFile("mem:///data/missing.parquet").commit();
      txn.newFastAppend().appendFile(file("b")).commit();
      txn.commitTransaction();

      assertThat(liveFiles(catalog.loadTable(id))).isEqualTo(2);
    }
  }

  // ============================================================
  // Bug 21: a serializable catalog transaction pinned the tables it read at
  // the versions FileIOCatalog.commitTransaction read, not the versions the
  // transaction read, so a change landing before the commit's own read went
  // unseen, and the transaction committed on a table that had changed under
  // it (write skew). The transaction passes what it read of each table, as
  // it first read it; the commit checks it on the state it builds on, and the
  // record holds it until it lands (a read witness), so a change landing
  // after that read fails it too. Found by TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class SerializableReadSkew {

    private org.apache.iceberg.DataFile file(String name) {
      return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
          .withPath("mem:///data/" + name + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(LocalCatalogMode.class)
    void changeToAScannedTableBeforeTheRecordLandsFailsTheCommit(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog first = mode.catalog(io, "mem:///w", "c", Map.of());
      LogCatalog second = mode.catalog(io, "mem:///w", "c", Map.of());
      Namespace ns = Namespace.of("ns");
      first.createNamespace(ns);
      Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
      TableIdentifier read = TableIdentifier.of(ns, "read");
      TableIdentifier written = TableIdentifier.of(ns, "written");
      first.createTable(read, schema).newFastAppend().appendFile(file("r0")).commit();
      first.createTable(written, schema);

      org.apache.iceberg.catalog.CatalogTransaction txn =
          first.createTransaction(
              org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SERIALIZABLE);
      org.apache.iceberg.catalog.Catalog txc = txn.asCatalog();
      assertThat(txc.loadTable(read).newScan().planFiles()).hasSize(1);
      txc.loadTable(written).newFastAppend().appendFile(file("w1")).commit();

      // The commit reads the catalog, checks the read on it, then writes its record. Another
      // writer changes the read table just before that write: of the catalog object, or an
      // append to the shared log, to the Append Blob log or to the stream log's stream.
      int[] writes = {0};
      Thread committer = Thread.currentThread();
      Runnable race = () -> {
        if (Thread.currentThread() == committer && writes[0]++ == 0) {
          second.loadTable(read).newFastAppend().appendFile(file("r1")).commit();
        }
      };
      if (mode.sharedLog) {
        LocalCatalogMode.sharedLog(io, "mem:///w/catalog-c").intercept(
            new org.intentlog.memory.InMemorySharedLog.Interceptor() {
              @Override
              public org.intentlog.memory.InMemorySharedLog.WriteFault beforeWrite(
                  org.intentlog.memory.InMemorySharedLog.Request request, byte[] payload) {
                if (request == org.intentlog.memory.InMemorySharedLog.Request.APPEND) {
                  race.run();
                }
                return org.intentlog.memory.InMemorySharedLog.WriteFault.NONE;
              }
            });
      } else if (mode.azureLog) {
        LocalCatalogMode.azureStore(io, "mem:///w/catalog-c").intercept((op, name) -> {
          if (op == org.intentlog.azure.InMemoryAppendBlobStore.Op.APPEND) {
            race.run();
          }
          return org.intentlog.azure.InMemoryAppendBlobStore.Fault.NONE;
        });
      } else if (mode.streamLog) {
        LocalCatalogMode.streamStore(io, "mem:///w/catalog-c").intercept((op, name) -> {
          if (op == org.intentlog.memory.InMemoryRecordStreams.Op.APPEND) {
            race.run();
          }
          return org.intentlog.memory.InMemoryRecordStreams.Fault.NONE;
        });
      } else {
        io.injectFaults(
            (location, strategy) -> {
              if (location.equals("mem:///w/catalog-c")) {
                race.run();
              }
              return Fault.NONE;
            });
      }
      assertThatThrownBy(txn::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThat(writes[0]).as("the race ran").isPositive();
      io.injectFaults((location, strategy) -> Fault.NONE);
      if (mode.sharedLog) {
        LocalCatalogMode.sharedLog(io, "mem:///w/catalog-c").intercept(null);
      }
      if (mode.azureLog) {
        LocalCatalogMode.azureStore(io, "mem:///w/catalog-c").intercept(null);
      }
      if (mode.streamLog) {
        LocalCatalogMode.streamStore(io, "mem:///w/catalog-c").intercept(null);
      }

      assertThat(first.loadTable(written).currentSnapshot()).isNull();
    }
  }

  // ============================================================
  // Bug 22: an inline table's synthetic metadata location was
  // inline://<name>#<version>, and versions count from 1 for each table, so
  // a table created or renamed under a dropped table's name could reach the
  // location a handle to the dropped table had cached. BaseMetastoreTable-
  // Operations reloads only when the location changes, so the stale handle
  // kept the dropped table's metadata, skipped the UUID check, and committed
  // a delta built on it to the new table, which lost its snapshot. The
  // location now carries the table's id. Found by TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class StaleInlineHandle {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class,
        names = {"APPEND_TM", "CAS_TM", "COMPACT_TM", "APPEND_ML", "CAS_ML", "COMPACT_ML"})
    void handleToADroppedTableCannotCommitToItsSuccessor(LocalCatalogMode mode)
        throws IOException {
      LogCatalog catalog = mode.catalog(new InMemoryAtomicFileIO(), "mem:///w", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      TableIdentifier id = TableIdentifier.of("ns", "t");
      Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
      catalog.createTable(id, schema);
      Table stale = catalog.loadTable(id);
      stale.updateProperties().set("k", "v").commit();
      stale.refresh(); // caches the dropped table's version 2

      catalog.dropTable(id, false);
      catalog.createTable(id, schema);
      catalog.loadTable(id).newFastAppend().appendFile(file("a")).commit(); // also version 2

      assertThatThrownBy(() -> stale.newFastAppend().appendFile(file("b")).commit())
          .isInstanceOfAny(IllegalStateException.class, CommitFailedException.class);
      try (CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
          catalog.loadTable(id).newScan().planFiles()) {
        assertThat(tasks).extracting(t -> t.file().location())
            .containsExactly("mem:///data/a.parquet");
      }
    }
  }

  // ============================================================
  // Bug 24: committing a catalog transaction after another writer dropped a
  // table it updates threw NullPointerException from the requirement checks.
  // It now throws NoSuchTableException. Found by TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class TransactionOnADroppedTable {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(LocalCatalogMode.class)
    void commitAfterTheTableWasDroppedIsNoSuchTable(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(new InMemoryAtomicFileIO(), "mem:///w", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      TableIdentifier id = TableIdentifier.of("ns", "t");
      catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));

      org.apache.iceberg.catalog.CatalogTransaction txn =
          catalog.createTransaction(
              org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(id).newFastAppend().appendFile(file("a")).commit();
      catalog.dropTable(id, false);

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(NoSuchTableException.class);
      assertThat(catalog.tableExists(id)).isFalse();
    }
  }

  // ============================================================
  // Bug 25: a CAS that storage throttled until the retries ran out was
  // reported as CommitFailedException, and a throttled append escaped as a
  // raw failure. GCS reports a 429 or a 5xx as throttling, and the write
  // may have landed regardless: a 5xx can follow a write the service
  // applied, and the SDK's own retries report only the last attempt.
  // Iceberg deletes a commit's files on CommitFailedException, so a commit
  // that landed lost them. Running out of throttle retries is now an
  // ambiguous write, which the commit loop resolves by reading the catalog.
  // ============================================================

  @Nested
  class ThrottledWrites {

    private CatalogLog log(SupportsAtomicOperations io, int maxAppendCount, long throttleMinWaitMs) {
      return CatalogTestSupport.log(
          io,
          RACE_LOC,
          maxAppendCount,
          LogCatalogProperties.DEFAULT_MAX_APPEND_SIZE,
          LogCatalogProperties.DEFAULT_COMMITTED_RETENTION_MS,
          throttleMinWaitMs);
    }

    /** Fails conditional writes as {@code faults} says, in order; later writes succeed. */
    private void plan(InMemoryAtomicFileIO io, List<Fault> faults) {
      Iterator<Fault> next = faults.iterator();
      io.injectFaults((location, strategy) -> next.hasNext() ? next.next() : Fault.NONE);
    }

    private List<Fault> throttled(Fault first, int times) {
      List<Fault> faults = Lists.newArrayList(first);
      for (int i = 1; i < times; i++) {
        faults.add(Fault.THROTTLED);
      }
      return faults;
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 10_000})
    void writeThatLandedBeforeThrottlingRanOutIsCommitted(int maxAppendCount) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, maxAppendCount, 0);
      Replica<CatalogState> snap = seed(log, "a");
      int writes = io.history().size();

      plan(io, throttled(Fault.LANDED_THROTTLED, 8)); // every retry throttled
      new CatalogMutation(snap).createNamespace(Namespace.of("c")).commit(log);

      assertThat(io.history()).hasSize(writes + 1);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 10_000})
    void writeThrottledUntilTheRetriesRanOutIsRetried(int maxAppendCount) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, maxAppendCount, 0);
      Replica<CatalogState> snap = seed(log, "a");
      int writes = io.history().size();

      plan(io, throttled(Fault.THROTTLED, 8));
      new CatalogMutation(snap).createNamespace(Namespace.of("c")).commit(log);

      assertThat(io.history()).hasSize(writes + 1);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }

    @Test
    void throttlingThatNeverEndsIsCommitStateUnknown() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0, 0);
      Replica<CatalogState> snap = seed(log, "a");
      int writes = io.history().size();

      io.injectFaults((location, strategy) -> Fault.THROTTLED);
      // Nothing landed, but every throttled write might have.
      assertThatThrownBy(() -> new CatalogMutation(snap).createNamespace(Namespace.of("c")).commit(log))
          .isInstanceOf(CommitStateUnknownException.class);

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(io.history()).hasSize(writes);
    }

    @Test
    void interruptedBackoffIsCommitStateUnknown() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0, 1);
      Replica<CatalogState> snap = seed(log, "a");

      plan(io, List.of(Fault.LANDED_THROTTLED));
      Thread.currentThread().interrupt(); // the backoff's sleep throws at once
      try {
        assertThatThrownBy(() -> new CatalogMutation(snap).createNamespace(Namespace.of("c")).commit(log))
            .isInstanceOf(CommitStateUnknownException.class);
      } finally {
        Thread.interrupted();
      }
      assertThat(log.read().state().namespaces()).contains(Namespace.of("c"));
    }
  }

  // ============================================================
  // Bug 26: after an append lost its race, the commit bound the catalog's
  // new version with a metadata request (getLength), and if the retry had to
  // CAS (by size or count) it then read that version's content. Real storage
  // fails a read pinned to a version another writer has replaced in between
  // (a GCS read by generation, an S3 or ADLS read with If-Match), and with
  // the lost append still unresolved the commit reported its outcome
  // unknown: a concurrent compaction alone left a commit unknown. The commit
  // now reads the live version afresh. Found by TestMultiWriterProperties
  // with preemption and strict versions.
  // ============================================================

  @Nested
  class ReplacedVersionRead {

    @Test
    void compactionBetweenBindingAndReadingTheCatalogIsNotAmbiguous() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      io.failSupersededReads(true);
      CatalogLog appending = log(io, 10_000);
      Replica<CatalogState> stale = seed(appending, "a");

      // Another writer appends a large record.
      CatalogMutation big = new CatalogMutation(stale);
      for (String ns : List.of("x1", "x2", "x3", "x4")) {
        big.createNamespace(Namespace.of(ns));
      }
      big.commit(appending);
      Replica<CatalogState> afterBig = appending.read();
      long length = io.newInputFile(RACE_LOC).getLength();

      // The stale writer's small append fits its view but loses the race; at the new length it
      // must CAS. Just before it reads the version it bound, a third writer compacts.
      CatalogLog tight =
          CatalogTestSupport.log(
              io, RACE_LOC, 10_000, length, LogCatalogProperties.DEFAULT_COMMITTED_RETENTION_MS, 0);
      int[] reads = {0};
      io.injectReadFaults(
          location -> {
            if (reads[0]++ == 1) {
              new CatalogMutation(afterBig).createNamespace(Namespace.of("z")).commit(log(io, 0));
            }
            return ReadFault.NONE;
          });
      new CatalogMutation(stale).updateProperties(Namespace.of("a"), new HashMap<>(Map.of("k", "v")))
          .commit(tight);
      io.injectReadFaults(location -> ReadFault.NONE);

      Replica<CatalogState> result = appending.read();
      assertThat(result.state().namespaces()).contains(Namespace.of("x1"), Namespace.of("z"));
      assertThat(result.state().namespaceProperties(Namespace.of("a"))).containsEntry("k", "v");
    }
  }

  // ============================================================
  // CAS rebase: a CAS that loses a race re-reads the file and retries on top
  // of the new state when the transaction's preconditions still hold there,
  // instead of failing every concurrent CAS-mode commit. A transaction that
  // no longer holds fails without writing.
  // ============================================================

  @Nested
  class CasRebase {

    @Test
    void casConflictRebasesWhenTheTransactionStillHolds() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0);
      Replica<CatalogState> snap = seed(log, "a", "b");
      TableIdentifier t1 = TableIdentifier.of("a", "t1");
      TableIdentifier t2 = TableIdentifier.of("b", "t2");

      new CatalogMutation(snap).createTable(t1, "mem:///a/t1/v1.metadata.json").commit(log);
      new CatalogMutation(snap).createTable(t2, "mem:///b/t2/v1.metadata.json").commit(log);

      assertThat(io.rejected(AtomicOutputFile.Strategy.CAS)).isEqualTo(1);
      Replica<CatalogState> result = log.read();
      assertThat(result.state().location(t1)).isEqualTo("mem:///a/t1/v1.metadata.json");
      assertThat(result.state().location(t2)).isEqualTo("mem:///b/t2/v1.metadata.json");
    }

    @Test
    void casConflictThatNoLongerHoldsFailsWithoutWriting() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0);
      Replica<CatalogState> snap = seed(log, "a", "b");

      // a table created in a moves its children's version, which a's drop read
      TableIdentifier t = TableIdentifier.of("a", "t");
      new CatalogMutation(snap).createTable(t, "mem:///a/t/v1.metadata.json").commit(log);
      int writes = io.history().size();
      assertThatThrownBy(
              () -> new CatalogMutation(snap).dropNamespace(Namespace.of("a")).commit(log))
          .isInstanceOf(CommitFailedException.class);

      assertThat(io.history()).hasSize(writes);
      assertThat(log.read().state().namespaces()).contains(Namespace.of("a"));
    }

    @Test
    void casCreateRaceIsAlreadyExists() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = log(io, 0);
      Replica<CatalogState> snap = seed(log, "a");
      TableIdentifier t = TableIdentifier.of("a", "t");

      new CatalogMutation(snap).createTable(t, "mem:///a/t/v1.metadata.json").commit(log);
      assertThatThrownBy(() -> new CatalogMutation(snap).createTable(t, "mem:///a/t/v2.metadata.json").commit(log))
          .isInstanceOf(AlreadyExistsException.class);

      assertThat(log.read().state().location(t)).isEqualTo("mem:///a/t/v1.metadata.json");
    }
  }

  // ============================================================ Writers that store table metadata
  // differently, on one catalog -- a pointer writer (metadata files), an inline-TM writer and an
  // inline-ML writer -- and tables that leave inline storage and come back. Found by reading the
  // commit paths of a table leaving inline storage, and by TestCatalogFaultProperties with a
  // storage mode per writer. ============================================================

  private static final String WAREHOUSE = "mem:///w";
  private static final String CATALOG = WAREHOUSE + "/catalog-c";

  private static <C extends LogCatalog> C catalog(
      InMemoryAtomicFileIO io, LocalCatalogMode mode) {
    return mode.catalog(io, WAREHOUSE, "c", Map.of());
  }

  /** A catalog whose inline updates must fit in 2 KiB. */
  private static <C extends LogCatalog> C small(
      InMemoryAtomicFileIO io, LocalCatalogMode mode) {
    return mode.catalog(io, WAREHOUSE, "c", Map.of(FileIOCatalog.INLINE_MAX_UPDATE_SIZE, "2048"));
  }

  /** A value of {@code size} random characters, which compresses little. */
  private static String bigValue(int size) {
    java.util.Random random = new java.util.Random(size);
    StringBuilder value = new StringBuilder(size);
    for (int i = 0; i < size; i++) {
      value.append((char) ('!' + random.nextInt(90)));
    }
    return value.toString();
  }

  private static org.apache.iceberg.DataFile dataFile(String name) {
    return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
        .withPath("mem:///data/" + name + ".parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  private static List<String> dataFiles(Table table) {
    List<String> files = Lists.newArrayList();
    try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
        table.newScan().planFiles()) {
      tasks.forEach(task -> files.add(task.file().location()));
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    files.sort(String::compareTo);
    return files;
  }

  /** Each snapshot's manifest list, with what a reader takes from each manifest's entry. */
  private static Map<Long, List<String>> manifestLists(InMemoryAtomicFileIO io, Table table) {
    Map<Long, List<String>> lists = new HashMap<>();
    for (org.apache.iceberg.Snapshot snapshot : table.snapshots()) {
      String list = snapshot.manifestListLocation();
      assertThat(list == null ? snapshot instanceof org.apache.iceberg.InlineSnapshot
              : io.newInputFile(list).exists())
          .as("snapshot %d has its manifest list (%s)", snapshot.snapshotId(), list)
          .isTrue();
      List<String> manifests = Lists.newArrayList();
      for (org.apache.iceberg.ManifestFile m : snapshot.allManifests(io)) {
        manifests.add(String.format("%s spec=%d seq=%d/%d snap=%d files=%d/%d/%d",
            m.path(), m.partitionSpecId(), m.sequenceNumber(), m.minSequenceNumber(),
            m.snapshotId(), m.addedFilesCount(), m.existingFilesCount(), m.deletedFilesCount()));
      }
      lists.put(snapshot.snapshotId(), manifests);
    }
    return lists;
  }

  private static CatalogState catalogFile(InMemoryAtomicFileIO io) {
    return catalogRead(io).state();
  }

  private static Replica<CatalogState> catalogRead(InMemoryAtomicFileIO io) {
    return CatalogTestSupport.log(io, CATALOG).read();
  }

  private final Namespace mixedNs = Namespace.of("ns");
  private final TableIdentifier mixed = TableIdentifier.of(mixedNs, "t");
  private final Schema intSchema =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  // ============================================================
  // Bug 27: a commit that gave an inline table a metadata file -- a pointer
  // writer's, or an inline writer's eviction -- set the location but kept
  // the inline metadata. Readers took the metadata file, but the next
  // checkpoint encoded the table as inline without its location, losing the
  // commit and every one after it; and an inline writer, seeing the table
  // still inline, applied its delta to the stale inline copy, losing the
  // same commits. A metadata-file commit now clears the inline state: a
  // table is a pointer table or an inline table, never both (SPEC.md).
  // ============================================================

  @Nested
  class MetadataFileCommitToAnInlineTable {

    @Test
    void pointerCommitSurvivesCompaction() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog inline = catalog(io, LocalCatalogMode.APPEND_TM);
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      FileIOCatalog compacting = catalog(io, LocalCatalogMode.CAS);
      inline.createNamespace(mixedNs);
      inline.createTable(mixed, intSchema).updateProperties().set("k", "1").commit();
      pointer.loadTable(mixed).updateProperties().set("k", "2").commit();

      compacting.createNamespace(Namespace.of("other"));

      assertThat(compacting.loadTable(mixed).properties()).containsEntry("k", "2");
      assertThat(catalogFile(io).isInlineTable(mixed)).isFalse();
    }

    @Test
    void inlineCommitBuildsOnAPointerCommit() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog inline = catalog(io, LocalCatalogMode.APPEND_TM);
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      inline.createNamespace(mixedNs);
      inline.createTable(mixed, intSchema).updateProperties().set("k", "1").commit();
      pointer.loadTable(mixed).updateProperties().set("k", "2").commit();

      inline.loadTable(mixed).updateProperties().set("j", "1").commit();

      assertThat(pointer.loadTable(mixed).properties())
          .containsEntry("k", "2")
          .containsEntry("j", "1");
    }

    @Test
    void evictionSurvivesCompaction() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog inline = small(io, LocalCatalogMode.APPEND_TM);
      FileIOCatalog compacting = small(io, LocalCatalogMode.CAS_TM);
      inline.createNamespace(mixedNs);
      inline.createTable(mixed, intSchema);
      String big = bigValue(6000);
      inline.loadTable(mixed).updateProperties().set("big", big).commit();
      assertThat(catalogFile(io).isInlineTable(mixed)).as("evicted").isFalse();

      compacting.createNamespace(Namespace.of("other"));

      assertThat(compacting.loadTable(mixed).properties()).containsEntry("big", big);
    }
  }

  // ============================================================ Bug 28: a metadata file written
  // for a table with inline manifest lists -- by a writer that does not inline them, or by an
  // eviction -- named no manifest list file for the inline snapshots. Iceberg wrote their manifests
  // as a v1 embedded list of paths, which reads back with sequence number 0, spec 0 and the
  // snapshot's own id for every manifest. The writer now writes each inline snapshot's list to an
  // Avro file first, and an inline-ML table can leave inline storage (it used to be kept inline
  // past the size limit instead). ============================================================

  @Nested
  class MetadataFileForInlineManifestLists {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS"})
    void pointerWriterKeepsTheManifestLists(LocalCatalogMode pointerMode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      FileIOCatalog pointer = catalog(io, pointerMode);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      ml.loadTable(mixed).newAppend().appendFile(dataFile("b")).commit();
      Map<Long, List<String>> before = manifestLists(io, ml.loadTable(mixed));

      pointer.loadTable(mixed).updateProperties().set("k", "v").commit();

      Table table = ml.loadTable(mixed);
      assertThat(manifestLists(io, table)).isEqualTo(before);
      assertThat(dataFiles(table))
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
    }

    @Test
    void evictionWritesTheManifestListsAndTheTableReturns() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = small(io, LocalCatalogMode.APPEND_ML);
      FileIOCatalog compacting = small(io, LocalCatalogMode.CAS_ML);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      Map<Long, List<String>> lists = manifestLists(io, ml.loadTable(mixed));

      // Too big for a delta or in full: the table leaves inline storage.
      ml.loadTable(mixed).updateProperties().set("big", bigValue(6000)).commit();
      assertThat(catalogFile(io).isInlineTable(mixed)).as("evicted").isFalse();
      assertThat(manifestLists(io, ml.loadTable(mixed))).isEqualTo(lists);

      // Full metadata still does not fit, so a new snapshot gets a manifest list file.
      ml.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();
      assertThat(catalogFile(io).isInlineTable(mixed)).isFalse();
      lists = manifestLists(io, ml.loadTable(mixed));
      compacting.createNamespace(Namespace.of("other"));
      assertThat(manifestLists(io, ml.loadTable(mixed))).isEqualTo(lists);

      // Once it fits in full, the next commit brings the table back, with an inline list for its
      // new snapshot.
      ml.loadTable(mixed).updateProperties().remove("big").commit();
      assertThat(catalogFile(io).isInlineTable(mixed)).as("re-inlined").isTrue();
      ml.loadTable(mixed).newAppend().appendFile(dataFile("c")).commit();
      compacting.createNamespace(Namespace.of("another"));

      Table table = ml.loadTable(mixed);
      Map<Long, List<String>> after = manifestLists(io, table);
      assertThat(after).containsAllEntriesOf(lists);
      assertThat(table.currentSnapshot()).isInstanceOf(org.apache.iceberg.InlineSnapshot.class);
      assertThat(dataFiles(table))
          .containsExactly(
              "mem:///data/a.parquet", "mem:///data/b.parquet", "mem:///data/c.parquet");
    }

    @Test
    void tableTooBigToCreateInlineGetsAMetadataFile() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = small(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      String big = bigValue(6000);

      ml.buildTable(mixed, intSchema).withProperty("big", big).create();

      assertThat(catalogFile(io).isInlineTable(mixed)).isFalse();
      assertThat(ml.loadTable(mixed).properties()).containsEntry("big", big);
    }

    @Test
    void createTransactionTooBigToInlineWritesItsManifestLists() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = small(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);

      org.apache.iceberg.Transaction create =
          ml.buildTable(mixed, intSchema).withProperty("big", bigValue(6000))
              .createTransaction();
      create.newFastAppend().appendFile(dataFile("a")).commit();
      create.newFastAppend().appendFile(dataFile("b")).commit();
      create.commitTransaction();

      assertThat(catalogFile(io).isInlineTable(mixed)).isFalse();
      Table table = ml.loadTable(mixed);
      assertThat(manifestLists(io, table)).hasSize(2);
      assertThat(dataFiles(table))
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
    }
  }

  // ============================================================
  // An inline-ML writer's commit to a pointer table brings the table back
  // inline in full mode. The old commit path chose full mode for it but
  // sent the full metadata without the new snapshot's manifest list, so the
  // table no longer loaded ("sentinel manifest-list location ... but no
  // pool entry"). Full mode now carries the manifest updates. Fixed with
  // Bug 28 by the single commit path.
  // ============================================================

  @Nested
  class InlineManifestListsIntoAPointerTable {

    @Test
    void firstAppendBringsThePointerTableInline() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      pointer.createNamespace(mixedNs);
      pointer.createTable(mixed, intSchema);

      ml.loadTable(mixed).newFastAppend().appendFile(dataFile("a")).commit();

      assertThat(catalogFile(io).isInlineTable(mixed)).isTrue();
      Table table = pointer.loadTable(mixed);
      assertThat(table.currentSnapshot()).isInstanceOf(org.apache.iceberg.InlineSnapshot.class);
      assertThat(dataFiles(table)).containsExactly("mem:///data/a.parquet");
    }
  }

  // ============================================================
  // Bug 29: an inline-ML snapshot's list is staged, and replayed, as a
  // delta against its parent's inline list. When the parent's list was a
  // file -- the snapshot of an inline-TM writer, which writes manifest list
  // files, or of a pointer writer, as when an inline-ML writer brings a
  // pointer table back inline -- the replay found no parent list and the
  // new snapshot lost every manifest it carried over. Such a snapshot now
  // carries its whole list.
  // ============================================================

  @Nested
  class InlineSnapshotOnAManifestListFile {

    @Test
    void appendThatReinlinesKeepsItsManifestList() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      pointer.createNamespace(mixedNs);
      pointer.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();

      ml.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();

      assertThat(catalogFile(io).isInlineTable(mixed)).isTrue();
      assertThat(dataFiles(pointer.loadTable(mixed)))
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM"})
    void inlineSnapshotKeepsItsParentsManifests(LocalCatalogMode other) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      FileIOCatalog writer = catalog(io, other);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      writer.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();

      ml.loadTable(mixed).newAppend().appendFile(dataFile("c")).commit();

      assertThat(dataFiles(writer.loadTable(mixed)))
          .containsExactly(
              "mem:///data/a.parquet", "mem:///data/b.parquet", "mem:///data/c.parquet");
    }
  }

  // ============================================================
  // Bug 30: a commit that writes full metadata -- a create, or a pointer
  // table coming back inline -- sent the manifest updates of its new inline
  // snapshots only if there were any. A snapshot that changes no manifests
  // (a delete that matched nothing) has none, so the replay registered no
  // list for it and the table no longer loaded ("sentinel manifest-list
  // location ... but no pool entry"). Found by TestCatalogFaultProperties.
  // Such a commit now sends the updates whenever it adds an inline
  // snapshot, and the replay registers every new inline snapshot's list.
  // ============================================================

  @Nested
  class InlineSnapshotWithNoManifestChanges {

    @Test
    void deleteThatMatchesNothingReinlines() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      pointer.createNamespace(mixedNs);
      pointer.createTable(mixed, intSchema);

      ml.loadTable(mixed).newDelete().deleteFile("mem:///data/missing.parquet").commit();

      Table table = pointer.loadTable(mixed);
      assertThat(table.currentSnapshot()).isNotNull();
      assertThat(manifestLists(io, table).get(table.currentSnapshot().snapshotId())).isEmpty();
    }

    @Test
    void createTransactionWithASnapshotThatChangesNothing() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);

      org.apache.iceberg.Transaction create = ml.newCreateTableTransaction(mixed, intSchema);
      create.newDelete().deleteFile("mem:///data/missing.parquet").commit();
      create.commitTransaction();

      Table table = ml.loadTable(mixed);
      assertThat(table.currentSnapshot()).isNotNull();
      assertThat(manifestLists(io, table).get(table.currentSnapshot().snapshotId())).isEmpty();
    }
  }

  // ============================================================
  // Bug 31: a commit applied its staged inline manifest lists to any
  // snapshot in its metadata, including ones already committed: a rule for
  // in-place manifest rewrites, which no producer performs. Lists must stay
  // staged on the table handle until a commit lands, since Iceberg's
  // transaction retry re-stages them only if the table changed; then a
  // commit whose outcome its writer did not learn -- it landed, but the
  // catalog could not be read back (CommitStateUnknownException) -- leaves
  // its stage behind, the handle's next commit sends it again for the now
  // committed snapshot, and the replay lists that snapshot's manifests a
  // second time. Found by TestCatalogFaultProperties once the lists were
  // kept. Stages now apply only to the snapshots a commit adds; a committed
  // snapshot's list never changes.
  // ============================================================

  @Nested
  class StageOfACommitWithUnknownOutcome {

    @Test
    void nextCommitDoesNotReplayIt() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      Table table = ml.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();

      // The append lands, but its writer cannot read the catalog back to learn so.
      boolean[] landed = {false};
      io.injectFaults(
          (location, strategy) -> {
            if (landed[0]) {
              return Fault.NONE;
            }
            landed[0] = true;
            return Fault.LANDED_AS_CONFLICT;
          });
      io.injectReadFaults(
          location -> landed[0] && location.equals(CATALOG) ? ReadFault.FAIL : ReadFault.NONE);
      assertThatThrownBy(() -> table.newAppend().appendFile(dataFile("b")).commit())
          .isInstanceOf(CommitStateUnknownException.class);
      io.injectFaults((location, strategy) -> Fault.NONE);
      io.injectReadFaults(location -> ReadFault.NONE);
      Map<Long, List<String>> lists = manifestLists(io, ml.loadTable(mixed));

      table.newFastAppend().appendFile(dataFile("c")).commit();

      Table reloaded = ml.loadTable(mixed);
      assertThat(manifestLists(io, reloaded)).containsAllEntriesOf(lists);
      assertThat(dataFiles(reloaded))
          .containsExactly(
              "mem:///data/a.parquet", "mem:///data/b.parquet", "mem:///data/c.parquet");
    }
  }

  // ============================================================
  // A checkpoint of a replayed catalog file held less than the replay did,
  // in two ways readers do not see. Dropping a table kept its inline
  // metadata and manifest lists, under an id never used again, until a
  // checkpoint left them out. A table that returned to inline storage had
  // no manifest list prefix, where a created one and a checkpoint have the
  // empty prefix; readers treat the two alike. Dropping a table now removes
  // its inline state, and a returning table gets the prefix a created one
  // does (now its metadata directory). Found by TestCatalogFaultProperties'
  // checkpoint round trip.
  // ============================================================

  @Nested
  class CheckpointOfAReplayedCatalog {

    @Test
    void droppedInlineTableLeavesNothing() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      int id = catalogFile(io).tableId(mixed);

      ml.dropTable(mixed, false);

      CatalogState file = catalogFile(io);
      assertThat(file.isInlineTable(id)).isFalse();
      assertThat(file.snapshotManifests(id)).isEmpty();
      assertThat(CheckpointRoundTrip.difference(catalogRead(io))).isNull();
    }

    @Test
    void tableReturningInlineHasItsMetadataDirectoryAsPrefix() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog inline = small(io, LocalCatalogMode.APPEND_TM);
      inline.createNamespace(mixedNs);
      inline.createTable(mixed, intSchema);
      inline.loadTable(mixed).updateProperties().set("big", bigValue(6000)).commit();
      assertThat(catalogFile(io).isInlineTable(mixed)).as("evicted").isFalse();

      inline.loadTable(mixed).updateProperties().remove("big").commit();

      CatalogState file = catalogFile(io);
      assertThat(file.isInlineTable(mixed)).as("returned").isTrue();
      // as a created one has (the empty prefix until 2026-10-29, when it became the dictionary
      // entry manifests' names are under)
      assertThat(file.manifestListPrefix(file.tableId(mixed))).isEqualTo("mem:///w/ns/t/metadata/");
      assertThat(CheckpointRoundTrip.difference(catalogRead(io))).isNull();
    }
  }

  // ============================================================
  // Bug 32: a catalog transaction committed its tables' new inline-ML
  // snapshots with manifest lists staged on whichever handle to the table
  // the thread loaded first and that still held a stage: the transaction's
  // own if none, but another's if that one held a stage left from a table
  // transaction that was abandoned, or whose commit failed before it landed
  // (Bug 31 keeps such stages). The new snapshot then took no list of its
  // own: replay gave it its parent's, and the acknowledged append was lost.
  // A commit now takes each new snapshot's list from the snapshot, which
  // holds it, and nothing is staged. Found by TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class CatalogTransactionWithAnotherHandleStaged {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keepsItsOwnAppend(boolean failedCommit) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      // Another handle stages an append in a table transaction that does not land.
      org.apache.iceberg.Transaction other = ml.loadTable(mixed).newTransaction();
      other.newFastAppend().appendFile(dataFile("b")).commit();
      if (failedCommit) {
        io.injectReadFaults(location -> ReadFault.FAIL);
        assertThatThrownBy(other::commitTransaction).isInstanceOf(RuntimeException.class);
        io.injectReadFaults(location -> ReadFault.NONE);
      }

      org.apache.iceberg.catalog.CatalogTransaction txn =
          ml.createTransaction(org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(mixed).newFastAppend().appendFile(dataFile("c")).commit();
      txn.commitTransaction();

      assertThat(dataFiles(ml.loadTable(mixed)))
          .containsExactly("mem:///data/a.parquet", "mem:///data/c.parquet");
    }
  }

  // ============================================================
  // Bug 33: a v3 snapshot that adds no rows (a delete that matched nothing,
  // or of a table's last file) has added-rows 0. An inline delta wrote the
  // field only when positive and replay rebuilt it as absent, which
  // BaseSnapshot rejects when first-row-id is set: no reader could replay
  // the catalog file, so the commit made every table unreadable. The delta
  // now writes added-rows whenever the snapshot has it. Found by
  // TestCatalogFaultProperties with v3 tables.
  // ============================================================

  @Nested
  class V3SnapshotThatAddsNoRows {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void replays(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      v3(catalog).newDelete().deleteFile("mem:///data/missing.parquet").commit();

      Table table = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(table.currentSnapshot().firstRowId()).isEqualTo(0L);
      assertThat(table.currentSnapshot().addedRows()).isEqualTo(0L);
      assertThat(CheckpointRoundTrip.difference(catalogRead(io))).isNull();
    }
  }

  // ============================================================
  // Bug 34: a manifest list entry's first_row_id was stored only when not
  // zero, so the first data manifest of a v3 table, whose rows start at 0,
  // lost it: read inline, its files had no row ids, and a manifest list
  // file written for it (by a pointer writer or an eviction) gave it a new
  // range, which a later manifest's already held. The entry now stores
  // first_row_id whenever the manifest has one. Found by
  // TestCatalogFaultProperties with v3 tables.
  // ============================================================

  @Nested
  class V3FirstManifest {

    @Test
    void keepsItsRowIds() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      ml.createNamespace(mixedNs);
      v3(ml).newFastAppend().appendFile(dataFile("a")).commit();
      ml.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();
      Map<String, Long> expected = Map.of("mem:///data/a.parquet", 0L, "mem:///data/b.parquet", 1L);
      assertThat(rowIds(ml.loadTable(mixed))).as("inline").isEqualTo(expected);

      pointer.loadTable(mixed).updateProperties().set("k", "v").commit();

      assertThat(rowIds(ml.loadTable(mixed))).as("manifest list files").isEqualTo(expected);
    }
  }

  // ============================================================
  // Bug 35: a manifest list file for an inline snapshot of a v3 table was
  // written in v3, which needs the snapshot's first row id. A table
  // upgraded from v2 keeps the snapshots it had, which have none, so no
  // metadata file could be written for it: it could not leave inline
  // storage, and a writer that does not inline could not commit to it. A
  // snapshot without row ids now gets a v2 list, as it had when written.
  // Found by TestCatalogFaultProperties with v3 tables.
  // ============================================================

  @Nested
  class TableUpgradedToV3 {

    @Test
    void leavesInlineStorage() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      ml.loadTable(mixed)
          .updateProperties()
          .set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3")
          .commit();
      Map<Long, List<String>> before = manifestLists(io, ml.loadTable(mixed));

      pointer.loadTable(mixed).updateProperties().set("k", "v").commit();

      assertThat(manifestLists(io, ml.loadTable(mixed))).isEqualTo(before);
      // The next snapshot gives a's manifest row ids, after b's, which a fast append lists first.
      ml.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();
      assertThat(rowIds(ml.loadTable(mixed)))
          .isEqualTo(Map.of("mem:///data/a.parquet", 1L, "mem:///data/b.parquet", 0L));
    }
  }

  // ============================================================
  // Bug 36: the first snapshot of a table upgraded to v3 gives row ids to
  // the data manifests it keeps from before the upgrade. The catalog's
  // inline lists hold one entry per manifest path, shared by the table's
  // snapshots, and the snapshot sent only the manifests its parent's list
  // lacked: the kept manifests' new first row ids were dropped, so their
  // files never had row ids inline, and a manifest list file written for
  // the snapshot later gave them a range another manifest held. Updating
  // the shared entry would change the parent's list (design.md I3a), so
  // such a commit now writes a metadata file, which holds each snapshot's
  // list exactly; the table returns inline with a later update. Found by
  // TestCatalogFaultProperties with v3 tables.
  // ============================================================

  @Nested
  class FirstSnapshotAfterAnUpgradeToV3 {

    @Test
    void givesRowIdsToTheFilesItKeeps() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      ml.loadTable(mixed)
          .updateProperties()
          .set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3")
          .commit();
      Map<Long, List<String>> before = manifestLists(io, ml.loadTable(mixed));

      ml.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();

      // a's manifest gets row ids after b's, which a fast append lists first.
      Map<String, Long> expected = Map.of("mem:///data/a.parquet", 1L, "mem:///data/b.parquet", 0L);
      assertThat(rowIds(ml.loadTable(mixed))).isEqualTo(expected);
      assertThat(manifestLists(io, ml.loadTable(mixed))).containsAllEntriesOf(before);

      ml.loadTable(mixed).updateProperties().set("k", "v").commit();

      assertThat(catalogFile(io).isInlineTable(mixed)).as("returned").isTrue();
      assertThat(rowIds(ml.loadTable(mixed))).isEqualTo(expected);
      assertThat(manifestLists(io, ml.loadTable(mixed))).containsAllEntriesOf(before);
    }
  }

  // ============================================================
  // Bug 37: an inline delta has no update for the format version, and
  // computeDelta did not look at it. An upgrade alone left the delta
  // empty, which takes full mode, so it landed; an upgrade with any other
  // change in the same commit went as a delta without it, and was
  // acknowledged but lost. A format-version change now takes full mode.
  // Found by TestCatalogFaultProperties with v3 tables.
  // ============================================================

  @Nested
  class UpgradeWithAnotherChange {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void lands(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema);

      catalog.loadTable(mixed)
          .updateProperties()
          .set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3")
          .set("k", "v")
          .commit();

      Table table = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(((org.apache.iceberg.HasTableOperations) table).operations().current()
              .formatVersion())
          .isEqualTo(3);
      assertThat(table.properties()).containsEntry("k", "v");
    }
  }

  // ============================================================
  // Bug 38: an inline delta wrote a new snapshot's schema id only when it
  // was positive and not the base's current schema, and replay took an
  // absent id as the base's current schema. A snapshot written with
  // schema 0 on a base whose current schema is another -- a replace
  // transaction back to a table's first schema -- replayed with the other
  // schema. The schema id is now written whenever it is not the base's
  // current schema, 0 included. Found by reading the delta codec while
  // adding v3 tables to TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class SnapshotOfAReplaceToTheFirstSchema {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void keepsItsSchemaId(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema)
          .updateSchema()
          .addColumn("c", Types.IntegerType.get())
          .commit();

      org.apache.iceberg.Transaction replace =
          catalog.buildTable(mixed, intSchema).replaceTransaction();
      replace.newFastAppend().appendFile(dataFile("a")).commit();
      replace.commitTransaction();

      Table table = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(table.schema().schemaId()).isEqualTo(0);
      assertThat(table.currentSnapshot().schemaId()).isEqualTo(0);
    }
  }

  // ============================================================
  // Bug 39: an inline delta carried added and changed refs but not removed
  // ones. A commit that only removed refs left the delta empty, which takes
  // full mode; one with another change lost the removal: a replace
  // transaction that also reset the schema kept the replaced table's
  // current snapshot (its main branch), and a branch removed in a
  // transaction that set a property came back. A commit that removes a
  // ref now takes full mode. Found by TestCatalogFaultProperties with
  // replace transactions.
  // ============================================================

  @Nested
  class RemovedRef {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void replaceDropsTheCurrentSnapshot(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();
      catalog.loadTable(mixed).updateSchema().addColumn("c", Types.IntegerType.get()).commit();

      catalog.buildTable(mixed, intSchema).replaceTransaction().commitTransaction();

      Table table = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(table.currentSnapshot()).isNull();
      assertThat(dataFiles(table)).isEmpty();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void removeBranchAndTagWithAProperty(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      long snapshot = table.currentSnapshot().snapshotId();
      table.manageSnapshots().createBranch("b", snapshot).createTag("t", snapshot).commit();

      org.apache.iceberg.Transaction txn = catalog.loadTable(mixed).newTransaction();
      txn.manageSnapshots().removeBranch("b").removeTag("t").commit();
      txn.updateProperties().set("k", "v").commit();
      txn.commitTransaction();

      assertThat(catalog(io, LocalCatalogMode.APPEND).loadTable(mixed).refs())
          .containsOnlyKeys("main");
    }
  }

  // ============================================================
  // Bug 40: an inline delta's compact snapshot summary wrote a standard
  // count only when it was not zero, so a reader's summary lacked the
  // zero totals the writer's had ("total-delete-files": "0" and the like),
  // reading them as unknown. The typed fields now hold every count, 0
  // included; an entry they cannot hold exactly (an operation without a
  // name in the codec, a count not written as a plain number) is kept as
  // an extra entry rather than read back as "append" or failing the
  // commit. Found by TestInlineDeltaProperties.
  // ============================================================

  @Nested
  class SnapshotSummaryInADelta {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void keepsEveryEntry(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema);

      catalog.loadTable(mixed)
          .newFastAppend()
          .appendFile(dataFile("a"))
          .commit();

      Map<String, String> summary =
          catalog(io, LocalCatalogMode.APPEND).loadTable(mixed).currentSnapshot().summary();
      assertThat(summary)
          .containsEntry("total-delete-files", "0")
          .containsEntry("total-position-deletes", "0")
          .containsEntry("total-equality-deletes", "0");
    }
  }

  // ============================================================
  // Bug 41: an inline delta stores each new snapshot's timestamp relative
  // to the base's last-updated-ms, and replay resolved it against the
  // metadata as the delta's earlier updates left it, whose last-updated-ms
  // the first new snapshot had moved: a commit's later snapshots replayed
  // at the wrong times. Replay also stamps the snapshot-log entry of a
  // main-branch change with the commit's last-updated-ms, which is not the
  // time main moved in a transaction that changed a branch after it. Both
  // are now exact: timestamps resolve against the delta's base, and a
  // commit whose log entry has another time takes full mode. Found by
  // TestInlineDeltaProperties.
  // ============================================================

  @Nested
  class TimesInACommitOfSeveralChanges {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void replayAsWritten(LocalCatalogMode mode) throws InterruptedException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();

      org.apache.iceberg.Transaction txn = catalog.loadTable(mixed).newTransaction();
      txn.newFastAppend().appendFile(dataFile("b")).commit();
      Thread.sleep(5);
      txn.newFastAppend().appendFile(dataFile("c")).commit();
      Thread.sleep(5);
      txn.newFastAppend().appendFile(dataFile("d")).toBranch("b").commit();
      org.apache.iceberg.TableMetadata written =
          ((org.apache.iceberg.HasTableOperations) txn.table()).operations().current();
      txn.commitTransaction();

      org.apache.iceberg.TableMetadata read =
          ((org.apache.iceberg.HasTableOperations) catalog(io, LocalCatalogMode.APPEND)
                  .loadTable(mixed))
              .operations()
              .current();
      for (org.apache.iceberg.Snapshot s : written.snapshots()) {
        assertThat(read.snapshot(s.snapshotId()).timestampMillis())
            .as("snapshot %d", s.snapshotId())
            .isEqualTo(s.timestampMillis());
      }
      assertThat(read.snapshotLog()).isEqualTo(written.snapshotLog());
    }
  }

  // ============================================================
  // Bug 42: replay numbers a delta's new snapshots after the base's last
  // sequence number, in order, and advances next-row-id by their added
  // rows; the delta carries neither. A transaction that added a snapshot
  // and expired it before adding another left a gap, so the later
  // snapshot replayed with a sequence number one lower than its manifests
  // carry, and the table's last sequence number and next row id fell
  // behind: the next commit reused them. A commit whose numbers do not
  // follow now takes full mode. Found by TestInlineDeltaProperties.
  // ============================================================

  @Nested
  class SnapshotExpiredInTheTransactionThatAddedIt {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void leavesItsNumbersUsed(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      v3(catalog).newFastAppend().appendFile(dataFile("a")).commit();

      org.apache.iceberg.Transaction txn = catalog.loadTable(mixed).newTransaction();
      txn.newFastAppend().appendFile(dataFile("b")).stageOnly().commit();
      long staged =
          ((org.apache.iceberg.HasTableOperations) txn.table()).operations().current()
              .snapshots().stream()
              .mapToLong(org.apache.iceberg.Snapshot::snapshotId)
              .filter(id -> id != txn.table().currentSnapshot().snapshotId())
              .findFirst()
              .getAsLong();
      txn.expireSnapshots().expireSnapshotId(staged).cleanExpiredFiles(false).commit();
      txn.newFastAppend().appendFile(dataFile("c")).commit();
      org.apache.iceberg.TableMetadata written =
          ((org.apache.iceberg.HasTableOperations) txn.table()).operations().current();
      txn.commitTransaction();

      org.apache.iceberg.TableMetadata read =
          ((org.apache.iceberg.HasTableOperations) catalog(io, LocalCatalogMode.APPEND)
                  .loadTable(mixed))
              .operations()
              .current();
      assertThat(read.currentSnapshot().sequenceNumber())
          .isEqualTo(written.currentSnapshot().sequenceNumber());
      assertThat(read.lastSequenceNumber()).isEqualTo(written.lastSequenceNumber());
      assertThat(read.nextRowId()).isEqualTo(written.nextRowId());
    }
  }

  // ============================================================
  // Bug 43: the structural inline codec kept a metadata-log path as a
  // shared prefix plus a version number, and a number-like snapshot
  // summary value as an integer, rebuilding both from the number: a
  // prefix that took some of a zero-padded version's zeros ("00009" and
  // "00010" share "000") lost one, so a table that returned inline listed
  // metadata files that do not exist; and a summary value "007" read
  // back as "7". The templates are now used only if they rebuild every
  // path exactly (versions keep their padding width), and a value is an
  // integer only if it reads back as the same text. Found by
  // TestInlineDeltaProperties.
  // ============================================================

  @Nested
  class StructuralCodecRebuildsWhatItStores {

    @Test
    void metadataLogOfATableReturningInline() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog pointer = catalog(io, LocalCatalogMode.APPEND);
      FileIOCatalog inline = catalog(io, LocalCatalogMode.APPEND_TM);
      pointer.createNamespace(mixedNs);
      pointer.createTable(mixed, intSchema);
      for (int i = 0; i < 11; i++) {
        pointer.loadTable(mixed).updateProperties().set("k", "v" + i).commit();
      }

      inline.loadTable(mixed).updateProperties().set("k", "inline").commit();

      assertThat(catalogFile(io).isInlineTable(mixed)).isTrue();
      List<org.apache.iceberg.TableMetadata.MetadataLogEntry> log =
          ((org.apache.iceberg.HasTableOperations) inline.loadTable(mixed)).operations()
              .current().previousFiles();
      assertThat(log).hasSizeGreaterThan(10);
      for (org.apache.iceberg.TableMetadata.MetadataLogEntry entry : log) {
        assertThat(io.newInputFile(entry.file()).exists()).as(entry.file()).isTrue();
      }
    }

    @Test
    void summaryValueThatLooksLikeANumber() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog inline = catalog(io, LocalCatalogMode.APPEND_TM);
      inline.createNamespace(mixedNs);
      inline.createTable(mixed, intSchema);

      inline.loadTable(mixed).newFastAppend().appendFile(dataFile("a")).set("custom", "007")
          .commit();

      assertThat(catalog(io, LocalCatalogMode.APPEND).loadTable(mixed).currentSnapshot()
              .summary())
          .containsEntry("custom", "007");
    }
  }

  // ============================================================
  // Bug 44: snapshot expiry deletes the manifests of expired snapshots
  // that no retained snapshot lists. With more refs than main, Iceberg's
  // ReachableFileCleanup finds those by removing each retained snapshot's
  // manifests from a set of candidates, comparing ManifestFile objects;
  // GenericManifestFile is equal by path, but an inline snapshot's
  // manifests were the catalog's own DecodedManifestFile, equal only to
  // itself. So no inline manifest was ever found in use: expiry deleted
  // every manifest an expired snapshot shared with a retained inline-ML
  // snapshot, and the table could no longer be read. Inline snapshots now
  // hold GenericManifestFile copies. Found by TestCatalogFaultProperties.
  // ============================================================

  @Nested
  class ExpiryOfATableWithATag {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_ML", "APPEND_TM", "APPEND"})
    void keepsTheManifestsOfRetainedSnapshots(LocalCatalogMode expiring) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      Table table = ml.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      long first = table.currentSnapshot().snapshotId();
      table.newFastAppend().appendFile(dataFile("b")).commit();
      table.manageSnapshots().createTag("t", table.currentSnapshot().snapshotId()).commit();

      catalog(io, expiring).loadTable(mixed).expireSnapshots().expireSnapshotId(first).commit();

      Table reloaded = ml.loadTable(mixed);
      // through the table's FileIO, which serves a manifest whose content the catalog holds
      for (org.apache.iceberg.ManifestFile m : reloaded.currentSnapshot().allManifests(io)) {
        assertThat(reloaded.io().newInputFile(m).exists()).as(m.path()).isTrue();
      }
      assertThat(dataFiles(reloaded))
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
    }
  }

  // ============================================================
  // Bug 45: the catalog decoded an inline manifest's partition summaries
  // as its own PartitionFieldSummary class, and Iceberg's Avro manifest
  // list writer takes only its GenericPartitionFieldSummary records. So a
  // manifest list file could not be written with a manifest of a
  // partitioned inline-ML table: a writer that does not inline could not
  // commit to the table (ClassCastException), nor could the table leave
  // inline storage. The summaries are now decoded as
  // GenericPartitionFieldSummary. Found by TestCatalogFaultProperties
  // with partition-spec changes.
  // ============================================================

  @Nested
  class PartitionedInlineManifestLists {

    private final org.apache.iceberg.PartitionSpec byId =
        org.apache.iceberg.PartitionSpec.builderFor(intSchema).identity("id").build();

    private org.apache.iceberg.DataFile partitioned(String name) {
      return org.apache.iceberg.DataFiles.builder(byId)
          .withPath("mem:///data/" + name + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .withPartitionPath("id=1")
          .build();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM"})
    void takeACommitFromAWriterThatDoesNotInlineThem(LocalCatalogMode writer) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      ml.buildTable(mixed, intSchema).withPartitionSpec(byId).create()
          .newFastAppend().appendFile(partitioned("a")).commit();

      catalog(io, writer).loadTable(mixed).newFastAppend().appendFile(partitioned("b")).commit();

      assertThat(dataFiles(ml.loadTable(mixed)))
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
    }

    @Test
    void leaveInlineStorage() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = small(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      ml.buildTable(mixed, intSchema).withPartitionSpec(byId).create()
          .newFastAppend().appendFile(partitioned("a")).commit();

      ml.loadTable(mixed).updateProperties().set("big", bigValue(6000)).commit();

      assertThat(catalogFile(io).isInlineTable(mixed)).as("evicted").isFalse();
      assertThat(dataFiles(ml.loadTable(mixed))).containsExactly("mem:///data/a.parquet");
    }
  }

  // ============================================================
  // Bug 46: an inline delta has no update for a v3 table's encryption keys,
  // and computeDelta did not compare them, so a key added or removed with
  // another change in the same commit was lost on replay (a commit that
  // changed only keys left the delta empty, which takes full mode). A
  // commit that changes the keys now takes full mode. Found by reading
  // computeDelta while adding TestInlineDeltaProperties; FileIOCatalog has
  // no table encryption of its own, so this replays the delta directly.
  // ============================================================

  @Nested
  class EncryptionKeysInADelta {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void replay(boolean structural) {
      InlineMetadataCodec codec =
          structural ? InlineMetadataCodecs.STRUCTURAL : InlineMetadataCodecs.JSON_GZIP;
      org.apache.iceberg.TableMetadata base =
          codec.decodeFull(
              codec.encode(
                  org.apache.iceberg.TableMetadata.newTableMetadata(
                      intSchema, org.apache.iceberg.PartitionSpec.unpartitioned(),
                      org.apache.iceberg.SortOrder.unsorted(), "mem:///w/ns/t",
                      Map.of("format-version", "3"))),
              "inline://base");
      org.apache.iceberg.TableMetadata next =
          org.apache.iceberg.TableMetadata.buildFrom(base)
              .addEncryptionKey(
                  new org.apache.iceberg.encryption.BaseEncryptedKey(
                      "k1", java.nio.ByteBuffer.wrap(new byte[] {1, 2, 3}), "kek", Map.of()))
              .setProperties(Map.of("k", "v"))
              .build();

      List<InlineDeltaCodec.DeltaUpdate> delta = InlineDeltaCodec.computeDelta(base, next, "");

      if (delta != null) {
        CatalogState.Builder builder =
            CatalogState.builder()
                .addInlineTable(1, 0, "t", 1, codec.encode(base), codec.tag(), "");
        ProtoCodec.UpdateTableInlineAction.delta(
                1, 1, InlineDeltaCodec.encodeDelta(delta, next.lastUpdatedMillis()))
            .apply(builder);
        org.apache.iceberg.TableMetadata replayed =
            codec.decodeFull(builder.inlineMetadata(1), "inline://replayed");
        assertThat(replayed.encryptionKeys()).hasSize(1);
      }
    }
  }

  // ============================================================
  // Bug 47: dropTable returned false, which Catalog defines as "the table
  // did not exist", when its record conflicted with a concurrent commit to
  // the table (the record names the version it read). A drop does not
  // depend on the table's state, so it now retries on a fresh read until
  // it lands or the table is gone. Found by reading dropTable.
  // ============================================================

  @Nested
  class DropRacingACommit {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS", "APPEND_TM"})
    void dropsTheTable(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog dropping = catalog(io, mode);
      FileIOCatalog other = catalog(io, mode);
      dropping.createNamespace(mixedNs);
      dropping.createTable(mixed, intSchema);
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true; // just before the drop's write, another writer commits to the table
          other.loadTable(mixed).updateProperties().set("k", "v").commit();
        }
        return Fault.NONE;
      });

      boolean dropped = dropping.dropTable(mixed, false);

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(raced[0]).isTrue();
      assertThat(dropped).isTrue();
      assertThat(other.tableExists(mixed)).isFalse();
    }
  }

  // ============================================================
  // Bug 48: dropTable ignored purge, so a purged table's data files,
  // manifests, manifest lists and metadata files stayed in storage. A purge
  // now deletes them once the drop has landed, as BaseMetastoreCatalog
  // does (through CatalogUtil.dropTableData, skipping an inline table's
  // inline:// pseudo-locations). Found by reading dropTable.
  // ============================================================

  @Nested
  class DropWithPurge {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "APPEND_ML"})
    void deletesTheTablesFiles(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      table.newFastAppend().appendFile(dataFile("b")).commit();
      Table loaded = catalog.loadTable(mixed);
      List<String> files = Lists.newArrayList();
      for (org.apache.iceberg.Snapshot s : loaded.snapshots()) {
        s.allManifests(io).forEach(m -> files.add(m.path()));
        if (s.manifestListLocation() != null) {
          files.add(s.manifestListLocation());
        }
      }
      org.apache.iceberg.TableMetadata metadata =
          ((org.apache.iceberg.HasTableOperations) loaded).operations().current();
      if (!metadata.metadataFileLocation().startsWith("inline://")) {
        files.add(metadata.metadataFileLocation());
      }
      // through the table's FileIO, which serves a manifest whose content the catalog holds
      assertThat(files).isNotEmpty().allMatch(f -> loaded.io().newInputFile(f).exists());

      assertThat(catalog.dropTable(mixed, true)).isTrue();

      assertThat(files).noneMatch(f -> io.newInputFile(f).exists());
    }
  }

  // ============================================================ A drop that keeps a table's files
  // (purge false, Spark's DROP TABLE, REST's default) leaves a pointer table's metadata file, which
  // registerTable brings back, as any Iceberg catalog's dropped table comes back. An inline table's
  // metadata was only in the log, so its drop left its data files with nothing to name them. Such a
  // drop now first writes the table to its metadata directory, as a pointer table's is
  // (LogCatalogProperties.DROP_MATERIALIZE).
  // ============================================================

  @Nested
  class DropKeepingItsFiles {

    /** The metadata files under {@code location}'s metadata directory. */
    private List<String> metadataFiles(InMemoryAtomicFileIO io, String location) {
      List<String> files = Lists.newArrayList();
      io.listPrefix(location + "/metadata/").forEach(info -> {
        if (info.location().endsWith(".metadata.json")) {
          files.add(info.location());
        }
      });
      return files;
    }

    /** The manifest list files under {@code location}'s metadata directory. */
    private Set<String> listFiles(InMemoryAtomicFileIO io, String location) {
      Set<String> files = new HashSet<>();
      io.listPrefix(location + "/metadata/").forEach(info -> {
        if (info.location().contains("/snap-")) {
          files.add(info.location());
        }
      });
      return files;
    }

    /**
     * A table with four commits, loaded with its whole history read: a lazily loaded handle asked
     * for its history once its table is dropped reads it as the dropped table's (SNAPSHOT_PAGING.md
     * "Page GC"), where its blocks are sealed (suites run with snapshot paging on), so the tests
     * that compare a registered table with the handle as dropped read it first.
     */
    private Table populated(LogCatalog catalog) {
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      table.newFastAppend().appendFile(dataFile("b")).commit();
      table.newDelete().deleteFile(dataFile("a")).commit();
      table.newFastAppend().appendFile(dataFile("c")).commit();
      Table loaded = catalog.loadTable(mixed);
      loaded.snapshots();
      return loaded;
    }

    /** What registers from {@code file} is the table as it was dropped, every list a file. */
    private void registersAsDropped(
        LogCatalog catalog, InMemoryAtomicFileIO io, Table dropped, String file) {
      Table registered = catalog.registerTable(mixed, file);
      assertThat(registered.schema().asStruct()).isEqualTo(dropped.schema().asStruct());
      assertThat(registered.currentSnapshot().snapshotId())
          .isEqualTo(dropped.currentSnapshot().snapshotId());
      assertThat(registered.snapshots()).extracting(org.apache.iceberg.Snapshot::snapshotId)
          .containsExactlyElementsOf(Lists.newArrayList(
              Iterables.transform(dropped.snapshots(), org.apache.iceberg.Snapshot::snapshotId)));
      assertThat(registered.history()).isEqualTo(dropped.history());
      assertThat(dataFiles(registered)).isEqualTo(dataFiles(dropped));
      Set<String> lists = new HashSet<>();
      for (org.apache.iceberg.Snapshot s : registered.snapshots()) {
        assertThat(s.manifestListLocation()).doesNotStartWith("inline:");
        assertThat(io.newInputFile(s.manifestListLocation()).exists()).isTrue();
        lists.add(s.manifestListLocation());
      }
      assertThat(listFiles(io, dropped.location())).isEqualTo(lists);
      registered.newFastAppend().appendFile(dataFile("d")).commit();
      assertThat(dataFiles(catalog.loadTable(mixed))).contains("mem:///data/d.parquet");
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML", "CAS_ML", "MEMLOG_ML"})
    void writesTheTableToAFileThatRegisters(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, mode);
      Table table = populated(catalog);
      assertThat(metadataFiles(io, table.location())).isEmpty();

      assertThat(catalog.dropTable(mixed, false)).isTrue();

      assertThat(catalog.tableExists(mixed)).isFalse();
      List<String> written = metadataFiles(io, table.location());
      assertThat(written).hasSize(1);
      assertThat(dataFiles(table)).allMatch(path -> !path.isEmpty());
      registersAsDropped(catalog, io, table, written.get(0));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void aPurgeOrTheOptionOffWritesNothing(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, mode);
      Table table = populated(catalog);
      assertThat(catalog.dropTable(mixed, true)).isTrue();
      assertThat(metadataFiles(io, table.location())).isEmpty();

      LogCatalog off = mode.catalog(io, WAREHOUSE, "c",
          Map.of(LogCatalogProperties.DROP_MATERIALIZE, "false"));
      Table again = off.createTable(mixed, intSchema);
      again.newFastAppend().appendFile(dataFile("a")).commit();
      Set<String> lists = listFiles(io, again.location());
      assertThat(off.dropTable(mixed, false)).isTrue();
      assertThat(metadataFiles(io, again.location())).isEmpty();
      assertThat(listFiles(io, again.location())).isEqualTo(lists);
    }

    /**
     * A drop whose record loses to a commit to the table deletes what it wrote, and writes the
     * table as its next read has it: one metadata file, which names the racing commit's snapshot.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void aDropThatLosesItsRaceDeletesWhatItWrote(LocalCatalogMode mode) {
      java.util.concurrent.atomic.AtomicReference<Runnable> racer =
          new java.util.concurrent.atomic.AtomicReference<>();
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO() {
        @Override
        public org.apache.iceberg.io.OutputFile newOutputFile(String path) {
          Runnable race = path.endsWith(".metadata.json") ? racer.getAndSet(null) : null;
          if (race != null) {
            race.run();
          }
          return super.newOutputFile(path);
        }
      };
      LogCatalog catalog = catalog(io, mode);
      String location = populated(catalog).location();
      LogCatalog rival = catalog(io, mode);
      racer.set(() ->
          rival.loadTable(mixed).newFastAppend().appendFile(dataFile("r")).commit());

      assertThat(catalog.dropTable(mixed, false)).isTrue();

      assertThat(racer.get()).as("the rival raced the drop").isNull();
      List<String> written = metadataFiles(io, location);
      assertThat(written).hasSize(1);
      Table registered = catalog.registerTable(mixed, written.get(0));
      assertThat(dataFiles(registered)).contains("mem:///data/r.parquet");
      Set<String> lists = new HashSet<>();
      registered.snapshots().forEach(s -> lists.add(s.manifestListLocation()));
      assertThat(listFiles(io, location)).isEqualTo(lists);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void aCatalogTransactionsDropWritesTheTableToo(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, mode);
      Table table = populated(catalog);
      org.apache.iceberg.catalog.CatalogTransaction txn =
          catalog.createTransaction(
              org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().dropTable(mixed, false);
      txn.commitTransaction();

      assertThat(catalog.tableExists(mixed)).isFalse();
      List<String> written = metadataFiles(io, table.location());
      assertThat(written).hasSize(1);
      registersAsDropped(catalog, io, table, written.get(0));
    }
  }

  // ============================================================
  // Bug 49: replay of an inline delta built table metadata after each of its
  // updates, and TableMetadata.Builder.build checks the default partition
  // spec and sort order against the current schema. The writer applies all
  // of a commit's changes before one build, so a commit that changed the
  // schema and the spec together -- a replace transaction to a schema
  // without the column the old spec partitioned by -- left an intermediate
  // state that does not validate: replay threw, and no reader could load
  // the catalog. Replay now applies a delta's consecutive metadata updates
  // to one builder and builds it once. Found by TestInlineDeltaProperties.
  // ============================================================

  @Nested
  class ReplaceToASchemaWithoutThePartitionColumn {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void replays(LocalCatalogMode mode) {
      Schema withTs =
          new Schema(
              Types.NestedField.required(1, "id", Types.IntegerType.get()),
              Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()));
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.buildTable(mixed, withTs)
          .withPartitionSpec(org.apache.iceberg.PartitionSpec.builderFor(withTs).day("ts").build())
          .create();

      catalog.buildTable(mixed, intSchema).replaceTransaction().commitTransaction();

      Table table = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(table.schema().asStruct()).isEqualTo(intSchema.asStruct());
      assertThat(table.spec().isUnpartitioned()).isTrue();
    }
  }

  // ============================================================
  // Bug 50: an inline delta sent a new snapshot's list as the manifests it
  // adds to and removes from its parent's, and replay appended the added
  // ones to the parent's list. Iceberg lists a fast append's new manifest
  // first, so readers of an inline-ML table saw each list in another order
  // than its writer -- and than a pointer catalog -- which changes which
  // manifests a merge append later bins together. Each added manifest now
  // carries its position, and a snapshot whose kept manifests are not in
  // its parent's order replaces the list whole. Found by
  // TestInlineDifferentialProperties.
  // ============================================================

  @Nested
  class InlineManifestListOrder {

    @Test
    void isTheWritersOrder() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      Table table = ml.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      table.newFastAppend().appendFile(dataFile("b")).commit();
      List<Long> written =
          Lists.transform(table.currentSnapshot().allManifests(io),
              org.apache.iceberg.ManifestFile::snapshotId);

      Table read = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);

      assertThat(Lists.transform(read.currentSnapshot().allManifests(io),
              org.apache.iceberg.ManifestFile::snapshotId))
          .containsExactlyElementsOf(written)
          .first()
          .isEqualTo(read.currentSnapshot().snapshotId());
    }
  }

  // ============================================================
  // Bug 51: a manifest list entry's partition summaries were not written
  // when there were none, and decoded as null either way, so an
  // unpartitioned manifest, which lists none, read back as one with no
  // summaries (null), as a v1 manifest has. The entry now marks a null
  // list, and an empty one reads back empty. Found by
  // TestInlineDifferentialProperties.
  // ============================================================

  @Nested
  class UnpartitionedInlineManifest {

    @Test
    void hasAnEmptyListOfSummaries() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog ml = catalog(io, LocalCatalogMode.APPEND_ML);
      ml.createNamespace(mixedNs);
      ml.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();

      Table read = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);

      assertThat(read.currentSnapshot().allManifests(io))
          .allSatisfy(m -> assertThat(m.partitions()).isNotNull().isEmpty());
    }
  }

  // ============================================================
  // Bug 52: replay of an inline delta adds the commit's new schemas and
  // partition specs before it removes the ones the commit dropped, and
  // TableMetadata.Builder numbers each schema or spec it adds: the id of an
  // equal one it holds, else one past the highest (since Bug 189, past the
  // last it assigned). A transaction whose
  // expiry cleaned up unused specs and schemas and then went back to one of
  // them (dropped the partition field or column the removed one lacked)
  // had a fresh id from its writer, but on replay took the removed one's:
  // the default spec or current schema was missing, the writer reported
  // its commit's state unknown, and no reader could load the catalog. Such
  // a commit now goes in full. Found by TestInlineDeltaProperties.
  // ============================================================

  @Nested
  class ReturnToARemovedSpecOrSchema {

    private final Schema twoColumns =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void spec(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.buildTable(mixed, twoColumns)
          .withPartitionSpec(
              org.apache.iceberg.PartitionSpec.builderFor(twoColumns).identity("id").build())
          .create();
      table.updateSpec().addField("data").commit();

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.expireSnapshots().cleanExpiredMetadata(true).commit();
      txn.updateSpec().removeField("data").commit();
      txn.commitTransaction();

      Table read = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(read.spec().specId()).isEqualTo(table.spec().specId()).isEqualTo(2);
      assertThat(read.specs().keySet()).containsExactlyInAnyOrder(1, 2);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void schema(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.updateSchema().addColumn("data", Types.StringType.get()).commit();

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.expireSnapshots().cleanExpiredMetadata(true).commit();
      txn.updateSchema().deleteColumn("data").commit();
      txn.commitTransaction();

      Table read = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(read.schema().schemaId()).isEqualTo(table.schema().schemaId()).isEqualTo(2);
      assertThat(read.schemas().keySet()).containsExactlyInAnyOrder(1, 2);
    }
  }

  // ============================================================
  // Bug 53: FileIOCatalog's namespace operations and renameTable committed
  // once. Each record names the versions it read -- of its namespace, of
  // the parent of a namespace it creates or drops, of a table it renames --
  // and any change there bumps them: a table created in the namespace, a
  // sibling namespace created, its properties set. Such a race failed the
  // operation with CommitFailedException, though it depends on nothing the
  // other changed (two writers creating top-level namespaces at once), and
  // setProperties and removeProperties instead returned false, which
  // callers such as Spark ignore: the update was lost. Each now retries on
  // a fresh read, where it checks existence again. Found by reading
  // setProperties.
  // ============================================================

  @Nested
  class CatalogOperationsRacingAChange {

    private final Namespace other = Namespace.of("other");

    /** Runs {@code race} on another catalog just before {@code catalog}'s next write. */
    private void before(InMemoryAtomicFileIO io, java.util.function.Consumer<FileIOCatalog> race,
        LocalCatalogMode mode, boolean[] raced) {
      FileIOCatalog racer = catalog(io, mode);
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          race.accept(racer);
        }
        return Fault.NONE;
      });
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS"})
    void setAndRemoveProperties(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs, Map.of("old", "v"));
      boolean[] raced = {false};
      before(io, c -> c.createTable(TableIdentifier.of(mixedNs, "a"), intSchema), mode, raced);
      assertThat(catalog.setProperties(mixedNs, Map.of("k", "v"))).isTrue();
      assertThat(raced[0]).isTrue();

      raced[0] = false;
      before(io, c -> c.createTable(TableIdentifier.of(mixedNs, "b"), intSchema), mode, raced);
      assertThat(catalog.removeProperties(mixedNs, java.util.Set.of("old"))).isTrue();
      assertThat(raced[0]).isTrue();

      assertThat(catalog(io, mode).loadNamespaceMetadata(mixedNs)).isEqualTo(Map.of("k", "v"));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS"})
    void createAndDropNamespaces(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      boolean[] raced = {false};
      before(io, c -> c.createNamespace(other), mode, raced);
      catalog.createNamespace(mixedNs);
      assertThat(raced[0]).isTrue();

      raced[0] = false;
      before(io, c -> c.setProperties(mixedNs, Map.of("k", "v")), mode, raced);
      assertThat(catalog.dropNamespace(mixedNs)).isTrue();
      assertThat(raced[0]).isTrue();

      assertThat(catalog(io, mode).listNamespaces(Namespace.empty())).containsExactly(other);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS"})
    void renameTable(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createNamespace(other);
      catalog.createTable(mixed, intSchema);
      boolean[] raced = {false};
      before(io, c -> c.createTable(TableIdentifier.of(other, "a"), intSchema), mode, raced);

      catalog.renameTable(mixed, TableIdentifier.of(other, "t"));

      assertThat(raced[0]).isTrue();
      assertThat(catalog(io, mode).listTables(other))
          .containsExactly(TableIdentifier.of(other, "a"), TableIdentifier.of(other, "t"));
    }

    /** A retry checks existence again: a race the operation does depend on still fails it. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS"})
    void failOnARaceTheyDependOn(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      boolean[] raced = {false};
      before(io, c -> c.createNamespace(mixedNs), mode, raced);
      assertThatThrownBy(() -> catalog.createNamespace(mixedNs))
          .isInstanceOf(AlreadyExistsException.class);

      raced[0] = false;
      before(io, c -> c.createTable(mixed, intSchema), mode, raced);
      assertThatThrownBy(() -> catalog.dropNamespace(mixedNs))
          .isInstanceOf(NamespaceNotEmptyException.class);

      catalog.createNamespace(other);
      raced[0] = false;
      before(io, c -> c.dropNamespace(other), mode, raced);
      assertThatThrownBy(() -> catalog.setProperties(other, Map.of("k", "v")))
          .isInstanceOf(NoSuchNamespaceException.class);

      raced[0] = false;
      before(io, c -> c.createTable(TableIdentifier.of(mixedNs, "u"), intSchema), mode, raced);
      assertThatThrownBy(() -> catalog.renameTable(mixed, TableIdentifier.of(mixedNs, "u")))
          .isInstanceOf(AlreadyExistsException.class);
      assertThat(raced[0]).isTrue();
    }
  }

  // ============================================================
  // Bug 54: a table create's record names the version of the namespace it
  // read, which any change there bumps -- another table created or dropped
  // in it, its properties set -- and Iceberg takes a create's conflict to
  // mean the table exists: two writers creating different tables in a
  // namespace at once, and one got AlreadyExistsException ("Table was
  // created concurrently") for a table that did not exist. A create now
  // stages again on a fresh read, which fails if the table exists by then.
  // Found while fixing Bug 53.
  // ============================================================

  @Nested
  class CreateRacingAChangeToItsNamespace {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS", "APPEND_TM", "APPEND_ML"})
    void createsTheTable(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      FileIOCatalog racer = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      TableIdentifier first = TableIdentifier.of(mixedNs, "first");
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          racer.createTable(first, intSchema);
        }
        return Fault.NONE;
      });

      catalog.buildTable(mixed, intSchema).createTransaction().commitTransaction();
      Table table = catalog.loadTable(mixed);

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(raced[0]).isTrue();
      assertThat(table.schema().asStruct()).isEqualTo(intSchema.asStruct());
      assertThat(catalog(io, LocalCatalogMode.APPEND).listTables(mixedNs))
          .containsExactly(first, mixed);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS", "APPEND_TM"})
    void failsIfTheTableWasCreated(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      FileIOCatalog racer = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          racer.createTable(mixed, intSchema);
        }
        return Fault.NONE;
      });

      assertThatThrownBy(() -> catalog.createTable(mixed, intSchema))
          .isInstanceOf(AlreadyExistsException.class);

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(raced[0]).isTrue();
      assertThat(catalog(io, LocalCatalogMode.APPEND).listTables(mixedNs)).containsExactly(mixed);
    }
  }

  // ============================================================
  // Bug 55: of two writers renaming a table to the same name at once, the
  // one that lost got AlreadyExistsException: a rename that conflicted
  // was judged by its destination first, which the winner had just
  // created. Run after the other, it fails because its source is gone
  // (NoSuchTableException), as renameTable checks the source first; the
  // conflict now does too. Found by TestCatalogRaceProperties.
  // ============================================================

  @Nested
  class RenameRacingTheSameRename {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS", "APPEND_TM"})
    void reportsTheSourceGone(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      FileIOCatalog racer = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema);
      TableIdentifier to = TableIdentifier.of(mixedNs, "u");
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          racer.renameTable(mixed, to);
        }
        return Fault.NONE;
      });

      assertThatThrownBy(() -> catalog.renameTable(mixed, to))
          .isInstanceOf(NoSuchTableException.class);

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(raced[0]).isTrue();
      assertThat(catalog(io, mode).listTables(mixedNs)).containsExactly(to);
    }
  }

  // ============================================================
  // Bug 56: FileIOCatalog.initialize creates the catalog file if there is
  // none, and of two catalogs starting on a new warehouse at once, the one
  // whose create lost failed to initialize (CommitFailedException:
  // "Catalog creation failed: ... exists"); so did one whose create landed
  // with its reply lost (CommitStateUnknownException). Either now uses the
  // file that exists. Found by reading initialize.
  // ============================================================

  @Nested
  class InitializeRacingAnotherInitialize {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "CAS"})
    void usesTheOthersCatalog(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      boolean[] raced = {false};
      FileIOCatalog[] other = {null};
      io.injectFaults((location, strategy) -> {
        if (!raced[0]) {
          raced[0] = true;
          other[0] = catalog(io, mode); // just before this catalog's create
        }
        return Fault.NONE;
      });

      FileIOCatalog catalog = catalog(io, mode);

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(other[0]).isNotNull();
      other[0].createNamespace(mixedNs);
      assertThat(catalog.namespaceExists(mixedNs)).isTrue();
    }

    @Test
    void usesItsOwnCatalogWhoseReplyWasLost() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      boolean[] faulted = {false};
      int[] failingReads = {0};
      io.injectReadFaults(location -> failingReads[0]-- > 0 ? ReadFault.FAIL : ReadFault.NONE);
      io.injectFaults((location, strategy) -> {
        if (!faulted[0]) {
          faulted[0] = true;
          failingReads[0] = 1; // and the read that would settle it fails
          return Fault.LOST_REPLY;
        }
        return Fault.NONE;
      });

      FileIOCatalog catalog = catalog(io, LocalCatalogMode.APPEND);

      io.injectFaults((location, strategy) -> Fault.NONE);
      io.injectReadFaults(location -> ReadFault.NONE);
      assertThat(faulted[0]).isTrue();
      catalog.createNamespace(mixedNs);
      assertThat(catalog(io, LocalCatalogMode.APPEND).namespaceExists(mixedNs)).isTrue();
    }
  }

  // ============================================================
  // Bug 57: Iceberg's metadata tables (snapshots, history, refs,
  // partitions, metadata_log_entries; with inline manifest lists also
  // manifests and all_manifests) take the length of the table's metadata
  // file, and an inline table's metadata location is synthetic: each
  // failed with NotFoundException ("File does not exist: inline://..."),
  // so SELECT * FROM t.snapshots did not work on an inline table. A
  // table's FileIO now reads its current inline metadata location as a
  // file of the stored metadata's length (which cannot be opened), and is
  // the catalog's FileIO otherwise. Found by probing metadata tables.
  // ============================================================

  @Nested
  class MetadataTablesOfInlineTables {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML", "CAS_ML"})
    void readLikeAPointerTables(LocalCatalogMode mode) throws IOException {
      // latest_sequence_number derives from the order of timestamps, which a step of the wall
      // clock changes (ClockSteps). The runs take a fraction of a second: run them again then.
      ClockSteps clock = new ClockSteps();
      Map<String, List<String>> inline = metadataTables(mode, clock);
      Map<String, List<String>> pointer = metadataTables(LocalCatalogMode.APPEND, clock);
      for (int attempt = 1; clock.stepped() && attempt < 5; attempt++) {
        clock = new ClockSteps();
        inline = metadataTables(mode, clock);
        pointer = metadataTables(LocalCatalogMode.APPEND, clock);
      }
      org.junit.jupiter.api.Assumptions.assumeFalse(
          clock.stepped(), "the wall clock stepped during each of 5 attempts");
      assertThat(inline.keySet()).isEqualTo(pointer.keySet());
      for (String type : pointer.keySet()) {
        assertThat(inline.get(type)).as(type).isEqualTo(pointer.get(type));
      }
      assertThat(inline.get("SNAPSHOTS")).hasSize(3);
      assertThat(inline.get("ALL_MANIFESTS")).hasSize(6);
    }

    /**
     * A table's FileIO goes to Spark's workers serialized: there it is the catalog's FileIO, which
     * gives the metadata the table had when serialized its length, and no other.
     */
    @Test
    void ioSerializes() throws Exception {
      CasFileIO catalogIO = new CasFileIO();
      catalogIO.newOutputFile("mem:///data/a").createOrOverwrite().close();
      String location = "inline://ns.t#1.2";
      InlineMetadataFileIO io = InlineMetadataFileIO.of(catalogIO);
      io.current(new InlineMetadataFileIO.Metadata(location, 42L));
      assertThat(io.newInputFile(location).getLength()).isEqualTo(42L);
      assertThatThrownBy(() -> io.newInputFile(location).newStream())
          .isInstanceOf(UnsupportedOperationException.class);

      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(bytes)) {
        out.writeObject(io);
      }
      FileIO copy;
      try (java.io.ObjectInputStream in =
          new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
        copy = (FileIO) in.readObject();
      }

      assertThat(copy).isInstanceOf(InlineMetadataFileIO.class);
      assertThat(copy.newInputFile("mem:///data/a").exists()).isTrue();
      assertThat(copy.newInputFile(location).getLength()).isEqualTo(42L);
      assertThatThrownBy(() -> copy.newInputFile(location).newStream())
          .isInstanceOf(UnsupportedOperationException.class);
      assertThat(copy.newInputFile("inline://ns.t#1.3").exists()).isFalse();
    }

    /**
     * A lazy load's metadata length is made only when asked for (encoding a table that replay holds
     * as fields), once, and a Java-serialized copy holds it.
     */
    @Test
    void aLazyLengthIsMadeOnFirstUse() throws Exception {
      String location = "inline://ns.t#1.2";
      java.util.concurrent.atomic.AtomicInteger made = new java.util.concurrent.atomic.AtomicInteger();
      InlineMetadataFileIO io = InlineMetadataFileIO.of(new CasFileIO());
      io.current(new InlineMetadataFileIO.Metadata(location, () -> {
        made.incrementAndGet();
        return 42L;
      }));
      assertThat(made).hasValue(0);

      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(bytes)) {
        out.writeObject(io);
      }
      assertThat(made).hasValue(1);
      FileIO copy;
      try (java.io.ObjectInputStream in =
          new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
        copy = (FileIO) in.readObject();
      }
      assertThat(copy.newInputFile(location).getLength()).isEqualTo(42L);
      assertThat(io.newInputFile(location).getLength()).isEqualTo(42L);
      assertThat(made).hasValue(1);
    }

    /**
     * Each metadata table's rows, as text, after three appends and a property change: snapshot
     * ids, timestamps and file names, which differ between catalogs, are left out. {@code clock}
     * looks at the wall clock after each commit.
     */
    private Map<String, List<String>> metadataTables(LocalCatalogMode mode, ClockSteps clock)
        throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      clock.stepped();
      for (String name : List.of("a", "b", "c")) {
        table.newFastAppend().appendFile(dataFile(name)).commit();
        clock.stepped();
      }
      table.updateProperties().set("k", "v").commit();
      clock.stepped();
      Map<String, List<String>> rows = new java.util.TreeMap<>();
      for (org.apache.iceberg.MetadataTableType type : org.apache.iceberg.MetadataTableType.values()) {
        Table metadata = catalog.loadTable(
            TableIdentifier.of("ns", "t", type.name().toLowerCase(java.util.Locale.ROOT)));
        List<String> found = Lists.newArrayList();
        if (type == org.apache.iceberg.MetadataTableType.POSITION_DELETES) {
          try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.ScanTask> tasks =
              metadata.newBatchScan().planFiles()) {
            tasks.forEach(task -> found.add("task"));
          }
        } else {
          try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
              metadata.newScan().planFiles()) {
            for (org.apache.iceberg.FileScanTask task : tasks) {
              try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.StructLike> data =
                  task.asDataTask().rows()) {
                data.forEach(row -> found.add(describe(metadata.schema(), row)));
              }
            }
          }
        }
        found.sort(String::compareTo);
        rows.put(type.name(), found);
      }
      return rows;
    }

    /** The row's fields that are the same in any catalog: counts, operations, names, sizes. */
    private String describe(Schema schema, org.apache.iceberg.StructLike row) {
      List<String> fields = Lists.newArrayList();
      List<Types.NestedField> columns = schema.columns();
      for (int i = 0; i < columns.size(); i++) {
        String name = columns.get(i).name();
        Object value = row.get(i, Object.class);
        boolean differs = name.contains("snapshot_id") || name.contains("timestamp")
            || name.contains("committed_at") || name.contains("made_current_at")
            || name.contains("path") || name.equals("file") || name.contains("summary")
            || name.equals("readable_metrics") || name.contains("length")
            || name.equals("data_file") || name.contains("last_updated")
            || name.equals("latest_schema_id") || name.equals("parent_id")
            || name.equals("manifest_list") || name.equals("added_snapshot_id")
            || name.equals("reference_snapshot_id");
        fields.add(name + "=" + (differs ? "*" : value));
      }
      return String.join(" ", fields);
    }
  }

  // ============================================================
  // Bug 58: replay of an inline delta logs one snapshot-log entry, main's
  // new snapshot at the commit's time, if main moved. A transaction that
  // moved main and back -- an append rolled back to where main was --
  // left main's ref as it was, so its delta set no ref, but Iceberg logs
  // main again: readers of an inline table lost that entry. computeDelta
  // checked only the time of the log's last entry; it now checks that
  // the log gained only what replay adds, and else sends the full
  // metadata. Found by TestInlineDifferentialProperties with catalog
  // transactions; a table transaction does it too.
  // ============================================================

  @Nested
  class MainMovedAndBack {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND", "APPEND_TM", "APPEND_ML"})
    void logsMainAgain(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      long first = table.currentSnapshot().snapshotId();

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.newFastAppend().appendFile(dataFile("b")).commit();
      txn.manageSnapshots().rollbackTo(first).commit();
      txn.commitTransaction();

      List<Long> log = Lists.transform(
          catalog(io, LocalCatalogMode.APPEND).loadTable(mixed).history(),
          org.apache.iceberg.HistoryEntry::snapshotId);
      assertThat(log).containsExactly(first, first);
    }
  }

  // ============================================================
  // Bug 59: FileIOCatalog did not override Catalog.name(), whose default
  // is toString(): a catalog was "FileIOCatalog{}" whatever it was named,
  // and so began its tables' names ("FileIOCatalog{}.ns.t"), which Iceberg
  // reports in scan and commit metrics. Overriding it needed a fix in the
  // iceberg fork first: BaseCatalogTransaction found a table by removing
  // the catalog's name, wherever it occurred, from the table's, so a
  // transaction on table t in namespace "c" of catalog "c" ("c.c.t")
  // looked for a table "t". It now knows a table by the identifier it was
  // loaded by. Found in a probe's output.
  // ============================================================

  @Nested
  class CatalogName {

    @Test
    void namesTheCatalogAndItsTables() {
      FileIOCatalog catalog = catalog(new InMemoryAtomicFileIO(), LocalCatalogMode.APPEND);
      catalog.createNamespace(mixedNs);

      assertThat(catalog.name()).isEqualTo("c");
      assertThat(catalog.createTable(mixed, intSchema).name()).isEqualTo("c.ns.t");
      assertThat(catalog.loadTable(mixed).name()).isEqualTo("c.ns.t");
      assertThat(catalog.loadTable(TableIdentifier.of("ns", "t", "snapshots")).name())
          .isEqualTo("c.ns.t.snapshots");
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(LocalCatalogMode.class)
    void commitsATransactionInANamespaceNamedLikeTheCatalog(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, mode);
      TableIdentifier table = TableIdentifier.of("c", "t");
      catalog.createNamespace(table.namespace());
      catalog.createTable(table, intSchema);

      org.apache.iceberg.catalog.CatalogTransaction txn =
          catalog.createTransaction(
              org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SERIALIZABLE);
      txn.asCatalog().loadTable(table).newFastAppend().appendFile(dataFile("a")).commit();
      txn.commitTransaction();

      assertThat(dataFiles(catalog(io, mode).loadTable(table)))
          .containsExactly(dataFile("a").location());
    }
  }

  // ============================================================
  // Bug 60: Iceberg 1.12.0 (apache/iceberg#14504) no longer takes a
  // table's last-updated-ms from a snapshot it adds, and logs main's move
  // to a snapshot at the snapshot's own time if the same builder added
  // it. Replay of an inline delta added each snapshot in a builder of its
  // own, without the writer's last-updated-ms: a commit that only added a
  // snapshot (a staged append) replayed at the reader's clock, and the
  // times of the next delta's snapshots, which it stores relative to that,
  // drifted. And computeDelta expected main's new log entry at the
  // commit's last-updated-ms, so on 1.12.0 nearly every append went in
  // full. Replay now adds a delta's snapshots in the builder that sets its
  // refs, at the writer's last-updated-ms, and computeDelta expects the
  // entry Iceberg logs. Found by TestInlineDeltaProperties,
  // TestInlineDifferentialProperties and TestCatalogFaultProperties on the
  // rebase onto Iceberg 1.12.0.
  // ============================================================

  @Nested
  class TimesOfAddedSnapshots {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void aCommitThatOnlyAddsASnapshotReplaysAsWritten(LocalCatalogMode mode)
        throws InterruptedException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("a")).commit();

      for (String file : List.of("b", "c")) {
        org.apache.iceberg.Transaction txn = catalog.loadTable(mixed).newTransaction();
        txn.newFastAppend().appendFile(dataFile(file)).stageOnly().commit();
        org.apache.iceberg.TableMetadata written =
            ((org.apache.iceberg.HasTableOperations) txn.table()).operations().current();
        txn.commitTransaction();
        Thread.sleep(5);

        org.apache.iceberg.TableMetadata read =
            ((org.apache.iceberg.HasTableOperations) catalog(io, LocalCatalogMode.APPEND)
                    .loadTable(mixed))
                .operations()
                .current();
        assertThat(read.lastUpdatedMillis())
            .as("last-updated-ms after staging %s", file)
            .isEqualTo(written.lastUpdatedMillis());
        for (org.apache.iceberg.Snapshot s : written.snapshots()) {
          assertThat(read.snapshot(s.snapshotId()).timestampMillis())
              .as("snapshot %d", s.snapshotId())
              .isEqualTo(s.timestampMillis());
        }
      }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anAppendGoesAsADelta(boolean structural) {
      InlineMetadataCodec codec =
          structural ? InlineMetadataCodecs.STRUCTURAL : InlineMetadataCodecs.JSON_GZIP;
      org.apache.iceberg.TableMetadata base =
          codec.decodeFull(
              codec.encode(
                  org.apache.iceberg.TableMetadata.newTableMetadata(
                      intSchema, org.apache.iceberg.PartitionSpec.unpartitioned(),
                      org.apache.iceberg.SortOrder.unsorted(), "mem:///w/ns/t",
                      Map.of("format-version", "2"))),
              "inline://base");
      long created = base.lastUpdatedMillis() + 1;
      org.apache.iceberg.Snapshot snapshot =
          org.apache.iceberg.InlineDeltaSnapshots.create(
              1, 7L, null, created, Map.of("operation", "append"), 0,
              "mem:///w/ns/t/metadata/snap-7.avro", null, null, null);
      // A commit a second after its snapshot was made: Iceberg logs main's move at the
      // snapshot's time and the commit at the commit's.
      org.apache.iceberg.TableMetadata next =
          org.apache.iceberg.TableMetadata.buildFrom(base)
              .setLastUpdatedMillis(created + 1000)
              .setBranchSnapshot(snapshot, org.apache.iceberg.SnapshotRef.MAIN_BRANCH)
              .build();
      assertThat(next.snapshotLog().get(0).timestampMillis()).isEqualTo(created);

      List<InlineDeltaCodec.DeltaUpdate> delta = InlineDeltaCodec.computeDelta(base, next, "");
      assertThat(delta).as("the append's delta").isNotNull();

      CatalogState.Builder builder =
          CatalogState.builder()
              .addInlineTable(1, 0, "t", 1, codec.encode(base), codec.tag(), "");
      ProtoCodec.UpdateTableInlineAction.delta(
              1, 1, InlineDeltaCodec.encodeDelta(delta, next.lastUpdatedMillis()))
          .apply(builder);
      org.apache.iceberg.TableMetadata replayed =
          codec.decodeFull(builder.inlineMetadata(1), "inline://replayed");
      assertThat(replayed.lastUpdatedMillis()).isEqualTo(next.lastUpdatedMillis());
      assertThat(replayed.snapshotLog()).isEqualTo(next.snapshotLog());
      assertThat(replayed.currentSnapshot().timestampMillis()).isEqualTo(created);
    }
  }

  // ============================================================
  // Bug 61: once a table commit lands, FileIOCatalog deletes the metadata
  // files that dropped out of the table's metadata log
  // (write.metadata.delete-after-commit.enabled). Through a FileIO with bulk
  // deletes (S3, GCS, ADLS), a delete that failed threw out of the commit,
  // so Iceberg reported a commit that had landed as failed, and a caller
  // that retried it committed twice. The non-bulk path logged and went on.
  // It now deletes with CatalogUtil.deleteFiles, which logs either kind of
  // failure, as Iceberg's own catalogs do. Found by reading FileIOCatalog
  // against Iceberg 1.12.0, which made deleteFiles public.
  // ============================================================

  @Nested
  class MetadataCleanupThatFails {

    @Test
    void leavesTheCommitThatLanded() {
      BulkDeletesFail io = new BulkDeletesFail();
      FileIOCatalog catalog = catalog(io, LocalCatalogMode.APPEND);
      catalog.createNamespace(mixedNs);
      Table table =
          catalog
              .buildTable(mixed, intSchema)
              .withProperty(
                  org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true")
              .withProperty(org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1")
              .create();
      table.newFastAppend().appendFile(dataFile("a")).commit();
      // Drops the table's first metadata file from its log, so the commit deletes it.
      table.newFastAppend().appendFile(dataFile("b")).commit();

      assertThat(io.bulkDeletes).as("bulk deletes").isPositive();
      assertThat(dataFiles(catalog(io, LocalCatalogMode.APPEND).loadTable(mixed)))
          .containsExactly(dataFile("a").location(), dataFile("b").location());
    }
  }

  // ============================================================
  // Bug 62: a replace transaction commits the table it built at its
  // start, snapshots included (Iceberg behavior A1). If the table was
  // inline with inline manifest lists, the handle held its snapshots as
  // inline snapshots. When another writer evicted the table in between
  // (a commit too big for the inline update limit, which writes the
  // snapshots' lists to files and drops them from the catalog's pool),
  // the replace brought the table back inline in full, naming those
  // snapshots by their sentinels, but sent lists only for the snapshots
  // it added: the table no longer loaded ("sentinel ... but no pool
  // entry"). A commit of full metadata now also sends the list of each
  // inline snapshot the table holds no list for. Found by
  // TestCatalogFaultProperties in a long run; it reproduces on the fork
  // before the rebase onto Iceberg 1.12.0 too.
  // ============================================================

  @Nested
  class ReplaceOfATableEvictedSinceItBegan {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keepsTheListsOfItsSnapshots(boolean orCreate) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = small(io, LocalCatalogMode.APPEND_ML);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      long first = table.currentSnapshot().snapshotId();

      org.apache.iceberg.Transaction replace =
          catalog.newReplaceTableTransaction(mixed, intSchema, orCreate);
      FileIOCatalog evicts = small(io, LocalCatalogMode.APPEND_ML);
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          // Too big for the 2 KiB inline update limit: the table leaves inline storage.
          evicts.loadTable(mixed).updateProperties().set("big", bigValue(2457)).commit();
        }
        return Fault.NONE;
      });
      replace.commitTransaction();
      assertThat(raced[0]).isTrue();

      Table read = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(manifestLists(io, read).get(first)).hasSize(1);
      assertThat(read.snapshot(first).addedDataFiles(io))
          .extracting(org.apache.iceberg.ContentFile::location)
          .containsExactly(dataFile("a").location());
    }
  }

  // ============================================================
  // Bug 63: an inline delta carries the schemas and partition specs a
  // commit added, and replay takes the table's last column and partition
  // ids up to the highest among them, as Iceberg does when it adds one. A
  // transaction that added a partition field, removed it again and expired
  // snapshots with metadata cleanup, which dropped the spec it had added,
  // left the last partition id above every spec's: the delta replayed to
  // the earlier one. Such a commit now goes in full. Found by
  // TestInlineDeltaProperties in a long run.
  // ============================================================

  @Nested
  class SpecAddedAndRemovedInOneCommit {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void replaysToItsLastPartitionId(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      table.newFastAppend().appendFile(dataFile("b")).commit();

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.updateSpec().addField("id").commit();
      txn.updateSpec().removeField("id").commit();
      txn.expireSnapshots()
          .expireOlderThan(System.currentTimeMillis() + 1)
          .retainLast(1)
          .cleanExpiredMetadata(true)
          .commit();
      org.apache.iceberg.TableMetadata written =
          ((org.apache.iceberg.HasTableOperations) txn.table()).operations().current();
      txn.commitTransaction();
      assertThat(written.specs()).as("the specs after the cleanup").hasSize(1);
      assertThat(written.lastAssignedPartitionId()).as("the written id").isEqualTo(1000);

      org.apache.iceberg.TableMetadata read =
          ((org.apache.iceberg.HasTableOperations) catalog(io, LocalCatalogMode.APPEND)
                  .loadTable(mixed))
              .operations()
              .current();
      assertThat(read.lastAssignedPartitionId())
          .as("the replayed id")
          .isEqualTo(written.lastAssignedPartitionId());
      // and the last spec id, which the removed spec's id raised (Bug 189 (reused schema id
      // regenerates))
      assertThat(written.lastSpecId()).as("the written spec counter").isEqualTo(1);
      assertThat(read.lastSpecId()).as("the replayed spec counter").isEqualTo(1);
    }

    /**
     * As for specs, a schema a transaction added and removed again raised the last schema id,
     * which no schema the table has holds: the commit goes in full, and replay keeps the counter.
     * The schema renames a column and back, so the last column id, which would send the commit in
     * full by itself, does not move.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void replaysToItsLastSchemaId(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      table.newFastAppend().appendFile(dataFile("b")).commit();

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.updateSchema().renameColumn("id", "key").commit();
      txn.updateSchema().renameColumn("key", "id").commit();
      txn.expireSnapshots()
          .expireOlderThan(System.currentTimeMillis() + 1)
          .retainLast(1)
          .cleanExpiredMetadata(true)
          .commit();
      org.apache.iceberg.TableMetadata written =
          ((org.apache.iceberg.HasTableOperations) txn.table()).operations().current();
      txn.commitTransaction();
      assertThat(written.schemasById()).as("the schemas after the cleanup").containsOnlyKeys(0);
      assertThat(written.lastColumnId()).as("the last column id").isEqualTo(1);
      assertThat(written.lastSchemaId()).as("the written counter").isEqualTo(1);

      Table read = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(((org.apache.iceberg.HasTableOperations) read).operations().current()
              .lastSchemaId())
          .as("the replayed counter")
          .isEqualTo(1);
      read.updateSchema().addColumn("y", Types.StringType.get()).commit();
      assertThat(read.schema().schemaId()).as("past the counter").isEqualTo(2);
    }
  }

  // ============================================================
  // Bug 65: Iceberg binds a table's default sort order to its current
  // schema, and its other sort orders unchecked, so an earlier order may
  // name a column dropped since. Replay of an inline delta adds each new
  // order with TableMetadata.Builder.addSortOrder, which binds it to the
  // schema current by then: the commit's. A transaction that sorted by a
  // column, sorted by another, and dropped the first committed a delta
  // whose replay threw ("Cannot find source column for sort field") on
  // every read of the catalog. Such a commit, and one whose new partition
  // spec does not bind to the commit's schema, now goes in full. Found by
  // TestInlineDeltaProperties in a long run.
  // ============================================================

  @Nested
  class SortOrderOnAColumnDroppedInOneCommit {

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
        value = LocalCatalogMode.class, names = {"APPEND_TM", "APPEND_ML"})
    void readsBack(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.updateSchema().addColumn("extra", Types.IntegerType.get()).commit();

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.replaceSortOrder().asc("extra").commit();
      txn.replaceSortOrder().asc("id").commit();
      txn.updateSchema().deleteColumn("extra").commit();
      org.apache.iceberg.TableMetadata written =
          ((org.apache.iceberg.HasTableOperations) txn.table()).operations().current();
      txn.commitTransaction();

      Table read = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(read.sortOrders()).hasSameSizeAs(written.sortOrders());
      assertThat(read.sortOrder().orderId()).isEqualTo(written.defaultSortOrderId());
      assertThat(read.schema().findField("extra")).isNull();
    }
  }

  // ============================================================
  // Bug 66: S3 Express caps an object at 10,000 parts, and Azure an
  // Append Blob at 50,000 blocks: an append past the cap fails. The
  // providers' FileIOs let the SDK error out raw, so the commit loop took
  // the append for ambiguous, re-read the catalog and appended again,
  // compacting only once the append count reached
  // fileio.catalog.max.append.count. With that set above the store's cap,
  // no writer ever compacted: every commit ended CommitStateUnknown, for
  // good. At the cap, an append that lost a race overshot it and recovered
  // only through the ambiguous path. The FileIOs now throw
  // SegmentLimitException, and the commit loop compacts by CAS. Found by
  // testing the hard limits TOO_MANY_PARTS.md described.
  // ============================================================

  @Nested
  class AppendsPastTheStoresLimit {

    @Test
    void anAppendCountAboveTheLimitCompacts() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      io.limitSegments(5);
      FileIOCatalog catalog =
          LocalCatalogMode.APPEND.catalog(
              io, WAREHOUSE, "c", Map.of(LogCatalogProperties.MAX_APPEND_COUNT, "100"));
      for (int i = 0; i < 12; i++) {
        catalog.createNamespace(Namespace.of("n" + i));
      }

      assertThat(catalog(io, LocalCatalogMode.APPEND).listNamespaces()).hasSize(12);
      assertThat(io.conditionalWrites().get(CATALOG))
          .as("compactions when the object is full")
          .containsSubsequence(
              AtomicOutputFile.Strategy.CAS, AtomicOutputFile.Strategy.APPEND, AtomicOutputFile.Strategy.APPEND, AtomicOutputFile.Strategy.APPEND, AtomicOutputFile.Strategy.APPEND,
              AtomicOutputFile.Strategy.CAS, AtomicOutputFile.Strategy.APPEND, AtomicOutputFile.Strategy.APPEND, AtomicOutputFile.Strategy.APPEND, AtomicOutputFile.Strategy.APPEND,
              AtomicOutputFile.Strategy.CAS);
    }

    @Test
    void anAppendThatLosesARaceToTheLimitCompacts() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      io.limitSegments(5);
      // A count just past the cap, so that only the cap makes a commit replace the object: at a
      // count of 5, B's writer would compact after its commit, before A resends
      Map<String, String> atTheLimit = Map.of(LogCatalogProperties.MAX_APPEND_COUNT, "6");
      FileIOCatalog a = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", atTheLimit);
      FileIOCatalog b = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", atTheLimit);
      for (int i = 0; i < 3; i++) {
        a.createNamespace(Namespace.of("n" + i)); // a CAS and three appends: four writes
      }
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          // the fifth, and no conflict with A's (a create under the root conflicts with one)
          b.setProperties(Namespace.of("n0"), Map.of("k", "v"));
        }
        return Fault.NONE;
      });

      // A read four records, appends, loses the race, and retries its append at the new length.
      a.createNamespace(Namespace.of("a"));

      io.injectFaults((location, strategy) -> Fault.NONE);
      assertThat(catalog(io, LocalCatalogMode.APPEND).namespaceExists(Namespace.of("a"))).isTrue();
      assertThat(io.conditionalWrites().get(CATALOG))
          .as("A compacted, its own record in the CAS")
          .hasSize(6)
          .last()
          .isEqualTo(AtomicOutputFile.Strategy.CAS);
    }
  }

  // ============================================================
  // Bug 71: a store caps the bytes of one append (an Azure AppendBlock:
  // 4 MiB before service version 2022-11-02, 100 MiB since), and an append
  // past the cap fails before landing, with the raw error the ADLS FileIO
  // lets out. The commit loop took the append for ambiguous, read the
  // catalog, found its record absent and appended it again, and after its
  // last attempt reported the commit unknown; every retry of it did the
  // same, unless the record took the file past
  // fileio.catalog.max.append.size, which compacts by CAS (a CAS is not
  // capped). fileio.catalog.inline.max.update.size does not keep a record
  // under the cap: it bounds each table's update, and a catalog
  // transaction's record holds one per table. SharedLog's
  // Capabilities.maxRecordBytes, which would say what the cap is, was never
  // read, and every provider reported 0. A FileIO now reports its cap
  // (SupportsAtomicOperations.maxAppendBytes; the ADLS FileIO's is its
  // client's AppendBlock limit), AtomicFileLog reports it less the record's
  // length prefix, and the commit loop writes a larger record by CAS; on a
  // log that cannot replace itself, it rejects the commit before sending it
  // (TOO_LARGE). Found by a review of the SharedLog SPI.
  // ============================================================

  @Nested
  class AppendsPastTheStoresSizeLimit {

    @Test
    void aRecordAboveTheLimitCompacts() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      io.limitAppendBytes(4096);
      FileIOCatalog catalog = catalog(io, LocalCatalogMode.APPEND);
      catalog.createNamespace(mixedNs);

      catalog.setProperties(mixedNs, Map.of("k", bigValue(8192)));

      assertThat(catalog(io, LocalCatalogMode.APPEND).loadNamespaceMetadata(mixedNs))
          .containsEntry("k", bigValue(8192));
      assertThat(io.conditionalWrites().get(CATALOG))
          .as("the commit compacted, its own record in the CAS")
          .last()
          .isEqualTo(AtomicOutputFile.Strategy.CAS);
    }

    @Test
    void aTransactionOfInlineUpdatesThatEachFitCompacts() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      io.limitAppendBytes(4096);
      Map<String, String> fits = Map.of(FileIOCatalog.INLINE_MAX_UPDATE_SIZE, "3072");
      FileIOCatalog catalog = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", fits);
      TableIdentifier other = TableIdentifier.of(mixedNs, "u");
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema);
      catalog.createTable(other, intSchema);
      assertThat(List.of(mixed, other))
          .as("both tables inline")
          .allMatch(id -> metadataLocation(catalog.loadTable(id)).startsWith("inline://"));
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(mixed).updateProperties().set("k", bigValue(2500)).commit();
      txn.asCatalog().loadTable(other).updateProperties().set("k", bigValue(2501)).commit();

      // each update fits in 3 KiB, and the record that holds both does not fit in 4
      txn.commitTransaction();

      FileIOCatalog reader = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", fits);
      assertThat(reader.loadTable(mixed).properties()).containsEntry("k", bigValue(2500));
      assertThat(reader.loadTable(other).properties()).containsEntry("k", bigValue(2501));
      assertThat(List.of(mixed, other))
          .as("each update fit the inline limit")
          .allMatch(id -> metadataLocation(reader.loadTable(id)).startsWith("inline://"));
      assertThat(io.conditionalWrites().get(CATALOG))
          .as("the commit compacted, its own record in the CAS")
          .last()
          .isEqualTo(AtomicOutputFile.Strategy.CAS);
    }

    private String metadataLocation(Table table) {
      return ((org.apache.iceberg.HasTableOperations) table)
          .operations()
          .current()
          .metadataFileLocation();
    }
  }

  // ============================================================
  // Bug 72: a shared log may serve a read from a replica that lags its
  // appends (P1: a read returns a prefix of the log). The commit loop
  // reads its own record through its receipt (P3), but a table handle
  // threw away the replica its commit landed in, and Iceberg refreshes the
  // handle right after a commit, by a fresh read of the log: on a replica
  // that had not caught up, the writer's table went back to the version
  // before its commit, and Iceberg, which refreshes to find the snapshot
  // it committed, skipped cleaning up its manifests.
  // Capabilities.readYourAppends, which said whether reads lag, was read by
  // nothing, and is gone. CatalogLog now keeps the newest replica its
  // catalog read or committed in, and a read that lags behind it serves it
  // instead (LogRuntime.read(floor)), on a log that cannot replace itself.
  // Found by a review of the SharedLog SPI.
  // ============================================================

  @Nested
  class ReadsThatLagACommit {

    /** Once armed, serves each fresh read one record behind the log, as a lagging replica would. */
    private final class Lagging implements org.intentlog.memory.InMemorySharedLog.Interceptor {
      boolean armOnNextAppend = false;
      boolean armed = false;

      @Override
      public void afterLanding(org.intentlog.memory.InMemorySharedLog.Request request) {
        if (armOnNextAppend && request == org.intentlog.memory.InMemorySharedLog.Request.APPEND) {
          armOnNextAppend = false;
          armed = true;
        }
      }

      @Override
      public org.intentlog.memory.InMemorySharedLog.ReadShape beforeRead(
          org.intentlog.memory.InMemorySharedLog.Request request) {
        return armed && request == org.intentlog.memory.InMemorySharedLog.Request.READ
            ? org.intentlog.memory.InMemorySharedLog.ReadShape.of(0, 1)
            : org.intentlog.memory.InMemorySharedLog.ReadShape.NORMAL;
      }
    }

    @Test
    void aWriterSeesItsOwnCommit() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      // no compaction, whose checkpoint would hold the commit and so hide the lag
      LogCatalog catalog = LocalCatalogMode.MEMLOG.catalog(
          io, WAREHOUSE, "c", Map.of(LogCatalogProperties.MAX_APPEND_COUNT, "10000"));
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      Lagging lagging = new Lagging();
      LocalCatalogMode.sharedLog(io, CATALOG).intercept(lagging);

      // the replica falls behind once the commit's record lands, after the commit read its base
      lagging.armOnNextAppend = true;
      table.newFastAppend().appendFile(dataFile("b")).commit();

      // the handle Iceberg refreshed after the commit, from the replica behind it
      assertThat(dataFiles(table))
          .as("the writer's table after its commit")
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
      assertThat(dataFiles(catalog.loadTable(mixed)))
          .as("the table, loaded again from the writer's catalog")
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
      lagging.armed = false;
      LogCatalog reader = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
      assertThat(dataFiles(reader.loadTable(mixed)))
          .as("the log, read in full")
          .containsExactly("mem:///data/a.parquet", "mem:///data/b.parquet");
    }
  }

  /**
   * Storage with prefix and bulk operations, as S3, GCS and ADLS have (a table's FileIO passes
   * bulk deletes on only for those), whose bulk deletes fail.
   */
  private static class BulkDeletesFail extends InMemoryAtomicFileIO
      implements org.apache.iceberg.io.DelegateFileIO {
    private int bulkDeletes = 0;

    @Override
    public void deleteFiles(Iterable<String> paths) {
      bulkDeletes += 1;
      throw new org.apache.iceberg.io.BulkDeletionFailureException(
          org.apache.iceberg.relocated.com.google.common.collect.Iterables.size(paths));
    }

    @Override
    public Iterable<org.apache.iceberg.io.FileInfo> listPrefix(String prefix) {
      throw new UnsupportedOperationException("listPrefix");
    }

    @Override
    public void deletePrefix(String prefix) {
      throw new UnsupportedOperationException("deletePrefix");
    }
  }

  private Table v3(FileIOCatalog catalog) {
    return catalog
        .buildTable(mixed, intSchema)
        .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3")
        .create();
  }

  private static Map<String, Long> rowIds(Table table) {
    Map<String, Long> ids = new HashMap<>();
    try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
        table.newScan().planFiles()) {
      tasks.forEach(task -> ids.put(task.file().location(), task.file().firstRowId()));
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return ids;
  }

  // ============================================================
  // Bug 64: a CAS write drops the committed transaction ids at or below its
  // watermark (now less fileio.catalog.committed.retention.ms) and records
  // the largest as the set's horizon, below which an id is unknown. Replay
  // asked the set about every record, so a record whose id was at or below
  // the horizon threw DedupHorizonExceededException on every read: the
  // catalog could not be read, nor compacted, by anyone. The record of a
  // writer whose clock was behind by more than the retention landed so; and
  // with retention 0, so did a writer's own CAS after a conflict, which
  // dropped the newer id of the commit it rebased on. Commits let the
  // exception escape too. Replay now rejects a record the set cannot vouch
  // for; a CAS write keeps the ids at or after its own; writers mint ids
  // above the horizon; and a commit whose id falls below it fails, or is
  // unknown if a write of it may have landed. Found by a review of the
  // committed-set docs (GC.md said the throw was unreachable).
  // ============================================================

  @Nested
  class CommittedSetHorizon {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final String location = "mem:///wh/catalog-gc";
    /** CAS only, and every CAS drops every id older than now. */
    private final CatalogLog log = CatalogTestSupport.log(io, location, 0, Long.MAX_VALUE, 0L);

    private Replica<CatalogState> read() {
      return log.read();
    }

    private Replica<CatalogState> commit(
        Replica<CatalogState> base, java.util.function.Consumer<CatalogMutation> change) {
      CatalogMutation mut = new CatalogMutation(base);
      change.accept(mut);
      return mut.commit(log);
    }

    private Replica<CatalogState> catalogWithTwoNamespaces() throws InterruptedException {
      new CatalogMutation(log.empty()).commit(log);
      commit(read(), mut -> mut.createNamespace(Namespace.of("x")).createNamespace(Namespace.of("y")));
      Thread.sleep(2);
      return read();
    }

    @Test
    void aCasAfterAConflictKeepsItsOwnRecord() throws InterruptedException {
      Replica<CatalogState> base = catalogWithTwoNamespaces();
      boolean[] raced = {false};
      io.injectFaults((loc, strategy) -> {
        if (!raced[0]) {
          raced[0] = true; // just before the first writer's CAS, a second commits
          try {
            Thread.sleep(2);
            commit(base, mut -> mut.updateProperties(Namespace.of("y"), Map.of("k", "second")));
            Thread.sleep(2);
          } catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
        }
        return Fault.NONE;
      });

      // Its CAS conflicts, rebases, and drops the second writer's newer id.
      commit(base, mut -> mut.updateProperties(Namespace.of("x"), Map.of("k", "first")));

      Replica<CatalogState> after = read();
      assertThat(after.state().namespaceProperties(Namespace.of("x"))).containsEntry("k", "first");
      assertThat(after.state().namespaceProperties(Namespace.of("y"))).containsEntry("k", "second");
    }

    @Test
    void aRecordBelowTheHorizonIsRejectedNotUnreadable() throws Exception {
      Replica<CatalogState> base = catalogWithTwoNamespaces();
      commit(base, mut -> mut.updateProperties(Namespace.of("x"), Map.of("k", "v")));
      Replica<CatalogState> compacted = read();
      long horizon = compacted.committed().horizon();
      assertThat(horizon).isPositive();

      // A record minted at the horizon, as by a writer whose clock is behind, or one that
      // stalled past the retention between minting it and appending it.
      ProtoCodec.Transaction late =
          new ProtoCodec.Transaction(
              UuidV7.newUuidV7(horizon, new java.util.Random(64)),
              List.of(new ProtoCodec.SetNamespacePropertyAction(
                  compacted.state().namespaceId(Namespace.of("y")), "late", "v")));
      byte[] record = ProtoCodec.encodeTransaction(late);
      byte[] file;
      try (InputStream in = io.newInputFile(location).newStream()) {
        file = in.readAllBytes();
      }
      io.seed(location, AtomicFileLog.extend(file, record)); // appended, as an append frames it

      Replica<CatalogState> after = read();
      assertThat(after.state().namespaceProperties(Namespace.of("y"))).doesNotContainKey("late");
      // ...and the catalog still takes commits.
      commit(after, mut -> mut.updateProperties(Namespace.of("y"), Map.of("next", "v")));
      assertThat(read().state().namespaceProperties(Namespace.of("y"))).containsEntry("next", "v");
    }

    @Test
    void aWriterBehindTheHorizonMintsAboveIt() throws Exception {
      Replica<CatalogState> base = catalogWithTwoNamespaces();
      // A checkpoint whose horizon is an hour ahead of this writer's clock, as a compaction by a
      // writer whose clock is ahead would leave.
      long ahead = System.currentTimeMillis() + 3_600_000L;
      Replica<CatalogState> current = read();
      CommittedSet withFuture =
          CommittedSet.builder()
              .inherit(current.committed().bytes())
              .add(UuidV7.newUuidV7(ahead, new java.util.Random(1)))
              .advanceHorizon(ahead) // a GC record of that writer, replayed into the checkpoint
              .build();
      io.seed(
          location,
          CatalogTestSupport.encodeFullFile(current.logId(), withFuture, current.state()));
      assertThat(read().committed().horizon()).isEqualTo(ahead);

      commit(read(), mut -> mut.updateProperties(Namespace.of("x"), Map.of("k", "v")));
      assertThat(read().state().namespaceProperties(Namespace.of("x"))).containsEntry("k", "v");
    }
  }

  // ============================================================
  // Bug 67: a transaction that read or updated a table and then dropped it
  // could never commit. CatalogFile.Mut staged the drop beside the read or
  // update, and replay rejects a record that drops a table it also reads or
  // updates (Bug 14), so the commit failed with CommitFailedException even
  // with nothing racing it, every time. updateTable and readTable already
  // refused a table the transaction dropped; dropTable now drops what the
  // transaction read or changed of the table, as dropNamespace drops its
  // pending property changes. The drop carries the same precondition, the
  // table's version, so the record means what the operations do in order.
  // Found by TestMultiWriterProperties' check that a commit nothing raced
  // is acknowledged, which the TLA+ model's oracle analysis motivated.
  // ============================================================

  @Nested
  class UpdateThenDropTable {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final CatalogLog log = log(io, APPEND);
    private final TableIdentifier table = TableIdentifier.of("a", "t");

    private Replica<CatalogState> seeded() {
      CatalogMutation create = new CatalogMutation(seed(log, "a"));
      create.createTable(table, "mem:///a/t/v0");
      create.commit(log);
      return log.read();
    }

    @Test
    void aTableUpdatedThenDroppedInOneTransactionIsDropped() {
      CatalogMutation txn = new CatalogMutation(seeded());
      txn.updateTable(table, "mem:///a/t/v1");
      txn.dropTable(table);
      txn.commit(log);
      assertThat(log.read().state().containsTable(table)).isFalse();
    }

    @Test
    void aTableReadThenDroppedInOneTransactionIsDropped() {
      CatalogMutation txn = new CatalogMutation(seeded());
      txn.readTable(table);
      txn.dropTable(table);
      txn.commit(log);
      assertThat(log.read().state().containsTable(table)).isFalse();
    }

    @Test
    void theDropStillConflictsWithAConcurrentUpdate() {
      CatalogMutation txn = new CatalogMutation(seeded());
      CatalogMutation other = new CatalogMutation(log.read());
      other.updateTable(table, "mem:///a/t/other");
      other.commit(log);
      txn.updateTable(table, "mem:///a/t/v1");
      txn.dropTable(table);
      assertThatThrownBy(() -> txn.commit(log)).isInstanceOf(CommitFailedException.class);
      assertThat(log.read().state().location(table)).isEqualTo("mem:///a/t/other");
    }
  }

  // ============================================================
  // Bug 68: a replace of a table another writer evicted since it began
  // sends the lists of the snapshots it loaded inline (Bug 62). A snapshot
  // whose parent it also sent sent its whole list, as if the parent's were
  // a file, and replay built that list on the parent's, which the same
  // commit had just sent: the parent's manifests appeared twice in the
  // child's list. The parent of a snapshot now counts as inline when the
  // commit sends its list. Found by TestCatalogFaultProperties in a long run
  // (an inline-ML writer's replace, with a pointer writer's row delta
  // inside its commit).
  // ============================================================

  @Nested
  class ReplaceThatSendsAParentsList {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keepsEachSnapshotsList(boolean byAPointerWriter) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = small(io, LocalCatalogMode.APPEND_ML);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      table.newFastAppend().appendFile(dataFile("b")).commit();
      Map<Long, List<String>> before = manifestLists(io, catalog.loadTable(mixed));

      org.apache.iceberg.Transaction replace =
          catalog.newReplaceTableTransaction(mixed, intSchema, false);
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(CATALOG)) {
          raced[0] = true;
          // Either takes the table out of inline storage, its lists to files.
          if (byAPointerWriter) {
            catalog(io, LocalCatalogMode.APPEND).loadTable(mixed)
                .newFastAppend().appendFile(dataFile("c")).commit();
          } else {
            small(io, LocalCatalogMode.APPEND_ML).loadTable(mixed)
                .updateProperties().set("big", bigValue(2457)).commit();
          }
        }
        return Fault.NONE;
      });
      replace.commitTransaction();
      assertThat(raced[0]).isTrue();

      Map<Long, List<String>> after =
          manifestLists(io, catalog(io, LocalCatalogMode.APPEND).loadTable(mixed));
      before.forEach((snapshot, list) -> assertThat(after.get(snapshot))
          .as("the manifest list of snapshot %d", snapshot)
          .isEqualTo(list));
    }
  }

  // ============================================================
  // Bug 69: a catalog transaction commits its updates of a table on the
  // table's current metadata, checking only the requirements Iceberg derives
  // from them; for an append, that its branch is unchanged. An expiry that
  // cleaned expired metadata since could have removed the partition spec of
  // the appended files, or the schema the snapshot names: the commit added a
  // snapshot the table could not read. It now checks each snapshot it adds
  // against the metadata it commits. Found by TestCatalogFaultProperties
  // once its expiries varied (fuzz5); the client-side commit of the same
  // append fails since Iceberg issue C11.
  // ============================================================

  @Nested
  class TransactionOverARemovedSpecOrSchema {

    /**
     * An append a catalog transaction staged on the table as it is now. Its update applies only on
     * that version, or where a retry of it would commit the same (Bug 70, errata D12): not on a
     * table that lost the partition spec its manifests name (Bug 69), and, for a pointer table,
     * not on one that lost its schema either. An inline-ML append's snapshot takes the schema of
     * the table it lands on, as a retry's does.
     */
    private org.apache.iceberg.catalog.CatalogCommit stagedAppend(FileIOCatalog catalog) {
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema);
      org.apache.iceberg.BaseTransaction txn =
          (org.apache.iceberg.BaseTransaction) catalog.loadTable(mixed).newTransaction();
      txn.newFastAppend().appendFile(dataFile("a")).commit();
      return org.apache.iceberg.catalog.ImmutableCatalogCommit.builder()
          .isolationLevel(org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT)
          .addTableChanges(
              org.apache.iceberg.catalog.ImmutableTableChange.builder()
                  .identifier(mixed)
                  .base(txn.startMetadata())
                  .commit(
                      org.apache.iceberg.catalog.TableCommit.create(
                          mixed, txn.startMetadata(), txn.currentMetadata()))
                  .build())
          .build();
    }

    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_ML"})
    void aRemovedSpecFailsTheCommit(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      org.apache.iceberg.catalog.CatalogCommit commit = stagedAppend(catalog(io, mode));

      // another writer partitions the table and expires its unpartitioned spec
      Table other = catalog(io, mode).loadTable(mixed);
      other.updateSpec().addField("id").commit();
      other.expireSnapshots().cleanExpiredMetadata(true).commit();
      assertThat(other.specs()).doesNotContainKey(0);

      assertThatThrownBy(() -> catalog(io, mode).commitTransaction(commit))
          .isInstanceOfAny(CommitFailedException.class, ValidationException.class);
      assertThat(catalog(io, mode).loadTable(mixed).currentSnapshot()).isNull();
    }

    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"APPEND", "APPEND_ML"})
    void aRemovedSchemaFailsAPointerTablesCommit(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      org.apache.iceberg.catalog.CatalogCommit commit = stagedAppend(catalog(io, mode));

      // another writer adds a column and expires the schema before it
      Table other = catalog(io, mode).loadTable(mixed);
      other.updateSchema().addColumn("c", Types.IntegerType.get()).commit();
      other.expireSnapshots().cleanExpiredMetadata(true).commit();
      assertThat(other.schemas()).doesNotContainKey(0);

      if (mode.inlineML) {
        // an inline-ML append's snapshot names no schema on the wire, and lands on the schema of
        // the table it lands on (SPEC_TM.md), as Iceberg's retry builds it
        catalog(io, mode).commitTransaction(commit);
        Table table = catalog(io, mode).loadTable(mixed);
        assertThat(table.currentSnapshot().schemaId()).isEqualTo(table.schema().schemaId());
      } else {
        assertThatThrownBy(() -> catalog(io, mode).commitTransaction(commit))
            .isInstanceOfAny(CommitFailedException.class, ValidationException.class);
        assertThat(catalog(io, mode).loadTable(mixed).currentSnapshot()).isNull();
      }
    }
  }

  /**
   * Bug 70: a catalog transaction checked a table it writes only by the requirements Iceberg
   * derives from its commit, between its first read of the table and the commit. A change those
   * requirements don't name went through and was lost or broke the table: another writer's
   * property change (a name mapping a schema update rewrote), a commit to another branch of it,
   * or a tag on a snapshot the transaction expired. A transaction's update of a table it writes
   * now applies only on the version it first read, unless it is an inline delta, which the
   * catalog's conflict encoding judges where it lands (errata D12): a pointer table's here.
   */
  @Nested
  class WrittenTableChangedSinceRead {

    @Test
    void aPropertyChangeFailsTheTransaction() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, LocalCatalogMode.APPEND);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema);
      // snapshot isolation: a serializable one fails first on its read of the table, which has
      // no snapshot
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(mixed).newFastAppend().appendFile(dataFile("a")).commit();

      // another writer sets a property, which no requirement of the append names
      catalog(io, LocalCatalogMode.APPEND).loadTable(mixed).updateProperties().set("k", "v").commit();

      // staged on the transaction's read, the pointer table's update applies only on the version it
      // was built on, and its record is rejected where it lands (docs/CATALOG_TRANSACTIONS.md "One
      // read"; a commit staged on a read of its own found the change there, and wrote nothing)
      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("whole: a metadata location");
      Table table = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(table.properties()).containsEntry("k", "v");
      assertThat(table.currentSnapshot()).isNull();
    }

    @ParameterizedTest
    @EnumSource(CatalogTransaction.IsolationLevel.class)
    void aTagOnASnapshotTheTransactionExpiresFailsIt(CatalogTransaction.IsolationLevel isolation) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = catalog(io, LocalCatalogMode.APPEND);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      long first = table.currentSnapshot().snapshotId();
      table.newFastAppend().appendFile(dataFile("b")).commit();
      CatalogTransaction txn = catalog.createTransaction(isolation);
      txn.asCatalog().loadTable(mixed).expireSnapshots().expireSnapshotId(first).commit();

      // another writer tags the snapshot the transaction expires
      catalog(io, LocalCatalogMode.APPEND)
          .loadTable(mixed)
          .manageSnapshots()
          .createTag("tag", first)
          .commit();

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(CommitFailedException.class);
      Table after = catalog(io, LocalCatalogMode.APPEND).loadTable(mixed);
      assertThat(after.refs()).containsKey("tag");
      assertThat(after.snapshot(first)).isNotNull();
    }
  }

  /**
   * Bug 73: a replace transaction's record merged as an append. A replace starts its table's
   * history afresh: its snapshot has no parent, and main moves to it. The record carries no ref
   * removal (a delta sends refs' final values), so it reads as an append to a table that had no
   * snapshot. Landing it on a changed table, the merge re-parented the snapshot onto main's head
   * and built its manifest list from the head's: the replaced files stayed. The fault fuzzer
   * found it at phase 2, before a writer pinned what Iceberg commits once (a replace removes
   * main). Replay no longer relies on the pin: a record that moves a ref the table has to a
   * snapshot starting a fresh history resets the ref (TableChange), which Iceberg commits once.
   */
  @Nested
  class ReplaceIsNotAnAppend {
    private final TableIdentifier table = TableIdentifier.of("db", "t");
    private final long first = 0x1111111111111111L;
    private final long replacement = 0x5555555555555555L;

    private ManifestFile manifest(String name, long snapshotId) {
      return new ProtoCodec.DecodedManifestFile(
          "mem:///db/t/metadata/" + name + ".avro", 4_096L, 0, 0, 0L, 0L, snapshotId,
          1, 0, 0, 10L, 0L, 0L, List.of(), null, null);
    }

    /** A snapshot's delta: a first snapshot of main (no parent), with its one manifest. */
    private byte[] firstSnapshot(long snapshotId, String manifest, String operation,
        org.apache.iceberg.TableMetadata base) {
      Map<String, String> summary = new HashMap<>();
      summary.put("operation", operation);
      summary.put("added-data-files", "1");
      summary.put("added-records", "10");
      summary.put("total-data-files", "1");
      summary.put("total-records", "10");
      return InlineDeltaCodec.encodeDelta(
          List.of(
              new InlineDeltaCodec.AddSnapshotUpdate(
                  snapshotId, "", summary, 0L, null, null, null, null, null, Footprint.BLIND),
              new InlineDeltaCodec.SetSnapshotRefUpdate("main", snapshotId, "branch", 0, 0L, 0L),
              new InlineDeltaCodec.AddManifestUpdate(snapshotId, manifest(manifest, snapshotId),
                  "", 0)),
          base.lastUpdatedMillis() + 1_000L,
          base);
    }

    @ParameterizedTest
    @ValueSource(strings = {"lamport-minus-properties", "concern-vector", "blind-append",
        "partition-vector", "manifest-window"})
    void aStaleReplaceConflicts(String encoding) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = CatalogTestSupport.log(io, "mem:///catalog");
      log.bootstrap(encoding);
      CatalogMutation create = new CatalogMutation(log.read());
      create.createNamespace(Namespace.of("db"));
      create.createTableInline(table, CatalogTestSupport.newInlineTable("mem:///db/t"),
          CatalogTestSupport.inlineTableCodec());
      create.commit(log);
      Replica<CatalogState> empty = log.read();
      CatalogMutation append = new CatalogMutation(empty);
      append.updateTableInlineDelta(table, firstSnapshot(first, "f2", "append",
          CatalogTestSupport.inlineMetadata(empty.state(), table)));
      append.commit(log);

      // a replace staged on main at the first snapshot, unpinned
      Replica<CatalogState> read = log.read();
      CatalogMutation replace = new CatalogMutation(read);
      replace.updateTableInlineDelta(table, firstSnapshot(replacement, "f5", "overwrite",
          CatalogTestSupport.inlineMetadata(read.state(), table)));
      // another writer's property change lands first
      CatalogMutation property = new CatalogMutation(log.read());
      property.updateTableInlineDelta(table, CatalogTestSupport.propertyDelta("k", "v",
          CatalogTestSupport.inlineMetadata(read.state(), table).lastUpdatedMillis() + 2_000L));
      property.commit(log);

      assertThatThrownBy(() -> replace.commit(log)).isInstanceOf(CommitFailedException.class);
      CatalogState state = log.read().state();
      org.apache.iceberg.TableMetadata after = CatalogTestSupport.inlineMetadata(state, table);
      assertThat(after.currentSnapshot().snapshotId()).isEqualTo(first);
      assertThat(after.properties()).containsEntry("k", "v");
    }
  }

  /**
   * Bug 74: a transaction could stage a namespace drop after creating an inline table in it.
   * dropNamespace counted the pointer tables the transaction creates, not the inline ones, so
   * the drop staged, and replay rejected the commit: a CommitFailedException with nothing
   * racing, where staging should have refused the drop. The multi-writer fuzzer found it once
   * its transactions created inline tables.
   */
  @Nested
  class DropNamespaceWithANewInlineTable {
    @Test
    void stagingRefusesTheDrop() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      CatalogLog log = CatalogTestSupport.log(io, "mem:///catalog");
      log.bootstrap(LamportEncoding.NAME);
      CatalogMutation create = new CatalogMutation(log.read());
      create.createNamespace(Namespace.of("c"));
      create.commit(log);

      CatalogMutation txn = new CatalogMutation(log.read());
      txn.createTableInline(TableIdentifier.of("c", "t"),
          CatalogTestSupport.newInlineTable("mem:///c/t"), CatalogTestSupport.inlineTableCodec());
      assertThatThrownBy(() -> txn.dropNamespace(Namespace.of("c")))
          .isInstanceOf(NamespaceNotEmptyException.class);
    }
  }

  /** A command of a rebase-oracle sample ({@link TestRebaseProperties}). */
  private static TableScript.Cmd cmd(TableScript.Kind kind, int a, int b, int c) {
    return new TableScript.Cmd(kind, a, b, c);
  }

  /**
   * Bug 75: a merged record kept delete files that Iceberg's retry drops. A merging producer
   * (MergingSnapshotProducer: a delete, an overwrite, a row delta, a rewrite) drops the delete
   * files older than every data file it keeps, which can apply to no row, from the delete manifests
   * it reads, which, as it removes any data file, is every one. Which ones depends on the table it
   * commits on: there, a delete of the last data file that lands after another commit added a
   * delete file, in another partition, must drop it too. The rebase oracle found it under
   * partition-vector. The merge now refuses a snapshot whose list keeps a delete manifest older
   * than its oldest data (Landing).
   */
  @Nested
  class DeleteFilesARetryDrops {
    @ParameterizedTest
    @ValueSource(strings = {PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME})
    void aDeleteOfTheLastDataFile(String encoding) {
      TestRebaseProperties.verify(encoding, 2, true, LocalCatalogMode.APPEND_ML,
          List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 2)),
          List.of(cmd(TableScript.Kind.EQUALITY_DELETE, 9, 5, 3),
              cmd(TableScript.Kind.BRANCH_APPEND, 4, 0, 5)),
          cmd(TableScript.Kind.DELETE_PARTITION, 10, 11, 10));
    }
  }

  /**
   * Bug 76: a merged record's row ids, in a table upgraded to v3. A commit gives row ids to every
   * data manifest of its snapshot's list that has none (one written before the upgrade), from the
   * table's next row id. A branch append on a head from before the upgrade did, and merged on a
   * table whose next row id had moved, it kept the ids it gave on its base, which the commits since
   * had given out too. Its record carried the manifest whole (its parent's list was a file), so
   * replay also changed the entry the table's other lists share for its path. And an append that
   * landed on a head whose manifests had none (in the merge's own probe, after a rollback) left
   * them without. The rebase oracle found both. The merge now moves the ids a record gave with its
   * own, and refuses a record that would change a shared entry, or that lands on manifests without
   * row ids (Landing).
   */
  @Nested
  class RowIdsOfManifestsWrittenBeforeTheUpgrade {
    @Test
    void aBranchAppendOnAHeadWithoutRowIds() {
      TestRebaseProperties.verify(BlindAppendEncoding.NAME, 2, true, LocalCatalogMode.APPEND_ML,
          List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 7), cmd(TableScript.Kind.UPGRADE, 11, 1, 10),
              cmd(TableScript.Kind.CREATE_BRANCH, 0, 10, 9),
              cmd(TableScript.Kind.EQUALITY_DELETE, 1, 4, 6),
              cmd(TableScript.Kind.SET_PROPERTY, 3, 10, 6)),
          List.of(cmd(TableScript.Kind.MERGE_APPEND, 9, 2, 2),
              cmd(TableScript.Kind.REPLACE_PARTITIONS, 4, 6, 1)),
          cmd(TableScript.Kind.BRANCH_APPEND, 11, 10, 0));
    }

    @Test
    void anAppendMergedOntoARollback() {
      TestRebaseProperties.verify(AdmitDeltasEncoding.register(), 2, true,
          LocalCatalogMode.APPEND_ML,
          List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
              cmd(TableScript.Kind.MERGE_APPEND, 6, 6, 10),
              cmd(TableScript.Kind.PARTITION_STATISTICS, 9, 0, 8),
              cmd(TableScript.Kind.SET_PROPERTY, 8, 2, 11),
              cmd(TableScript.Kind.ADD_PARTITION_FIELD, 8, 9, 8),
              cmd(TableScript.Kind.UPGRADE, 0, 10, 11), cmd(TableScript.Kind.RENAME_COLUMN, 4, 2, 0),
              cmd(TableScript.Kind.REPLACE_PARTITIONS, 3, 0, 9)),
          List.of(cmd(TableScript.Kind.ROLLBACK, 7, 4, 3)),
          cmd(TableScript.Kind.FAST_APPEND, 6, 7, 1));
    }
  }

  /**
   * Bug 77: the fault-free rebase oracle read a table with two deletion vectors for one data file.
   * A fuzzer's bug, not the catalog's: TableScript's merge row delta took its data file from a
   * scan, which drops column bounds unless it includes column stats, so it read the file's
   * partition as the default and gave its row delta a conflict detection filter for another one.
   * Iceberg's checks for concurrent delete files, deletion vectors among them, are scoped by that
   * filter, so Iceberg's own retry committed a second DV for the file, as did the merge under
   * partition-vector, which judges the same checks. The script's scans now include column stats
   * (a rewrite's new file also took the wrong bounds).
   */
  @Nested
  class ConcurrentDeletionVectors {
    @ParameterizedTest
    @ValueSource(strings = {LamportEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME})
    void aRowDeltaAfterAnotherDvForItsFile(String encoding) {
      TestRebaseProperties.verify(encoding, 3, true, LocalCatalogMode.APPEND_ML,
          List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 1)),
          List.of(cmd(TableScript.Kind.POSITION_DELETE, 3, 7, 0)),
          cmd(TableScript.Kind.MERGE_ROW_DELTA, 5, 11, 9));
    }
  }

  /**
   * Bug 78: a table handle whose table was dropped committed with no base. After a drop, a
   * handle's refresh threw NoSuchTableException once and left it no metadata; the next refresh
   * took the path of a table not created yet and returned none (Iceberg's other metastore
   * operations do the same). An update on the handle then read a null base: a properties update
   * failed with a NullPointerException, and a commit with no base would have created the table
   * again. The fault fuzzer found it at phase 3, where an expiry's file cleanup, which the fork
   * lets fail after the expiry commits, swallowed the first NoSuchTableException. A handle that
   * has loaded its table now reports the drop on every refresh.
   */
  @Nested
  class HandleToADroppedTable {
    @ParameterizedTest
    @EnumSource(LocalCatalogMode.class)
    void keepsReportingTheDrop(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      TableIdentifier id = TableIdentifier.of("ns", "t");
      catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
      Table handle = mode.catalog(io, "mem:///warehouse", "c", Map.of()).loadTable(id);
      catalog.dropTable(id, false);

      assertThatThrownBy(handle::refresh).isInstanceOf(NoSuchTableException.class);
      assertThatThrownBy(() -> handle.updateProperties().set("k", "v").commit())
          .isInstanceOf(NoSuchTableException.class);
      assertThatThrownBy(() -> handle.newTransaction().updateProperties().set("k", "v").commit())
          .isInstanceOf(NoSuchTableException.class);
      assertThat(catalog.tableExists(id)).isFalse();
    }
  }

  /**
   * Bug 79: a merged snapshot built its manifest list on a parent's inline list that was gone. A
   * delta's manifests are relative to its new snapshot's parent's inline list, which replay builds
   * the snapshot's list on where it lands. An eviction (here the first v3 commit of a branch, which
   * gave row ids to a manifest the inline lists held) writes the table's lists to files and drops
   * them, and a return to inline storage (the location change's full metadata) does not bring them
   * back. A staged append on main, whose parent was still main's head where it landed, merged
   * there with only its own manifest: its snapshot lost the parent's files. The merge checked the
   * parent's list only for a snapshot it moved onto another head. The merge's probe found it on a
   * table upgraded to v3 (TestRebaseProperties, once the oracle compared each snapshot's files);
   * every conflict encoding stamps every concern on an eviction, so none admitted such a record.
   * The merge now refuses a snapshot whose parent has no inline list where it lands (Landing).
   */
  @Nested
  class ParentListEvicted {
    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"APPEND_ML", "CAS_ML"})
    void aStagedAppendAfterAnEvictionAndAReturn(LocalCatalogMode mode) {
      TestRebaseProperties.verify(AdmitDeltasEncoding.register(), 2, false, mode,
          List.of(cmd(TableScript.Kind.BRANCH_APPEND, 9, 1, 11),
              cmd(TableScript.Kind.UPGRADE, 0, 0, 0),
              cmd(TableScript.Kind.LONG_OVERWRITE, 6, 6, 3)),
          List.of(cmd(TableScript.Kind.BRANCH_APPEND, 10, 7, 3),
              cmd(TableScript.Kind.SET_LOCATION, 10, 9, 8)),
          cmd(TableScript.Kind.STAGED_APPEND, 9, 10, 1));
    }
  }

  /**
   * Bug 80: a checkpoint's bytes depended on how its state's maps were built. A table's map of
   * snapshots to inline manifest lists became a HashMap when a builder changed it, and the
   * checkpoint wrote it in the map's iteration order, which depends on the map's history: a state
   * replayed from a checkpoint and the same state built on a replica (copied, then changed) wrote
   * different bytes. A catalog object never compared two writers' checkpoints, but every
   * checkpoint at one position must be the same (I11), as a shared log's compactors need; the
   * runtime's check of each fold of a read onto a replica against a replay of the whole view found
   * it. A checkpoint now writes everything it holds in maps in an order of the state, not of the
   * maps (ProtoCodec): by key, and a table's pool by its manifests' ordinals and its lists in the
   * table's snapshot order (SNAPSHOT_PAGING.md, "Lists").
   */
  @Nested
  class CheckpointOrderOfMaps {
    @Test
    void theOrderAStatesMapsWereBuiltInLeavesItsCheckpoint() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      // Unpaged whatever the suite's paging: the test needs every snapshot's list inline
      LogCatalog catalog = LocalCatalogMode.APPEND_ML.catalog(io, "mem:///wh", "bug80",
          Map.of(LogCatalogProperties.SNAPSHOT_BLOCK, "0"));
      catalog.createNamespace(Namespace.of("ns"));
      Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
      Table table = catalog.createTable(TableIdentifier.of("ns", "t"), schema);
      for (int i = 0; i < 24; i++) {
        table.newFastAppend()
            .appendFile(org.apache.iceberg.DataFiles.builder(table.spec())
                .withPath("mem:///data/f" + i + ".parquet")
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build())
            .commit();
      }
      CatalogState state = catalog.log().read().state();
      int tblId = state.tableId(TableIdentifier.of("ns", "t"));
      Map<String, ManifestFile> pool = state.manifestPool(tblId);
      Map<Long, List<String>> lists = state.snapshotManifests(tblId);
      assertThat(lists).hasSizeGreaterThan(20);

      // The same state, its table's pool (with each manifest's ordinal) and lists put back in the
      // reverse order
      Map<String, Integer> ordinals = state.poolOrdinals(tblId);
      CatalogState.Builder reordered = CatalogStateMachine.INSTANCE.toBuilder(state);
      reordered.removeSnapshotManifests(tblId, lists.keySet());
      List<String> paths = new ArrayList<>(pool.keySet());
      Collections.reverse(paths);
      paths.forEach(path -> reordered.addManifestToPool(tblId, pool.get(path), ordinals.get(path)));
      reordered.setNextOrdinal(tblId, state.nextOrdinal(tblId));
      List<Long> snapshots = new ArrayList<>(lists.keySet());
      Collections.reverse(snapshots);
      snapshots.forEach(id -> reordered.setSnapshotManifests(tblId, id, lists.get(id)));
      CatalogState other = reordered.build();

      assertThat(other.manifestPool(tblId)).isEqualTo(pool);
      assertThat(other.poolOrdinals(tblId)).isEqualTo(ordinals);
      assertThat(other.snapshotManifests(tblId)).isEqualTo(lists);
      assertThat(CatalogStateMachine.INSTANCE.encodeCheckpoint(other))
          .isEqualTo(CatalogStateMachine.INSTANCE.encodeCheckpoint(state));
    }
  }

  /**
   * Bug 81: a replace transaction's record merged as an append onto a racing schema change. A
   * replace restates the table's schema, partition spec and sort order, but its record is a delta
   * from the version it read, which carries only what differs there: on a table with no snapshot
   * whose schema was already the replacement's, a new snapshot, main and the properties. Landing
   * it on a version where another writer had added a column, a merging encoding found nothing in
   * common with the column's change and applied it, and the column stayed current; Iceberg's
   * retry of the replace rebuilds the replacement on that version and makes its schema current
   * again. Replay cannot tell such a record from a first append to an empty table (Bug 73), whose
   * merge is right, so the writer says what it is: a replace's delta restates its schema, partition
   * spec and sort order, as Iceberg's REST client does, and replay applies a delta that sets them
   * only on the version it read. The fault fuzzer found it (round ir2).
   */
  @Nested
  class ReplaceRestatesTheSchema {
    private final TableIdentifier id = TableIdentifier.of("ns", "t");
    private final Schema seed =
        new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @ParameterizedTest
    @ValueSource(strings = {"lamport", "lamport-minus-properties", "concern-vector",
        "blind-append", "partition-vector", "manifest-window"})
    void aReplaceRacingASchemaChangeKeepsItsSchema(String encoding) {
      for (LocalCatalogMode mode : List.of(LocalCatalogMode.APPEND_TM, LocalCatalogMode.APPEND_ML,
          LocalCatalogMode.CAS_TM, LocalCatalogMode.CAS_ML)) {
        // A writer that pins what Iceberg commits once, and one that leaves it to replay
        for (boolean pins : new boolean[] {true, false}) {
          racingReplace(encoding, mode, pins);
        }
      }
    }

    private void racingReplace(String encoding, LocalCatalogMode mode, boolean pins) {
      String described = mode.name() + (pins ? "" : ", unpinned");
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> props = Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      LogCatalog first = mode.catalog(io, "mem:///w", "c", props);
      if (!pins) {
        first.leavingCommitOnceUnpinned();
      }
      LogCatalog second = mode.catalog(io, "mem:///w", "c", props);
      first.createNamespace(Namespace.of("ns"));
      first.createTable(id, seed);

      org.apache.iceberg.Transaction replace = first.buildTable(id, seed).replaceTransaction();
      replace.newAppend().appendFile(file("f1")).commit();
      // The column lands just before the replace's first write to the catalog
      boolean[] raced = {false};
      io.injectFaults(
          (location, strategy) -> {
            if (!raced[0]) {
              raced[0] = true;
              second.loadTable(id).updateSchema().addColumn("c0", Types.IntegerType.get())
                  .commit();
            }
            return Fault.NONE;
          });
      replace.commitTransaction();
      io.injectFaults((location, strategy) -> Fault.NONE);

      Table table = mode.<LogCatalog>catalog(io, "mem:///w", "c", props).loadTable(id);
      assertThat(raced[0]).as(described).isTrue();
      assertThat(table.schema().findField("c0")).as(described).isNull();
      assertThat(table.currentSnapshot().addedDataFiles(table.io()))
          .as(described)
          .extracting(f -> f.location())
          .containsExactly("mem:///data/f1.parquet");
    }

    @Test
    void aReplaceCommitsADeltaThatRestatesItsSchemaSpecAndSortOrder() throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = LocalCatalogMode.APPEND_TM.catalog(io, "mem:///w", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      catalog.createTable(id, seed);

      org.apache.iceberg.Transaction replace = catalog.buildTable(id, seed).replaceTransaction();
      replace.newAppend().appendFile(file("f1")).commit();
      replace.commitTransaction();

      byte[] bytes;
      try (InputStream in = io.newInputFile("mem:///w/catalog-c").newStream()) {
        bytes = in.readAllBytes();
      }
      List<ProtoCodec.Transaction> records = CatalogTestSupport.decodeRecords(bytes);
      ProtoCodec.UpdateTableInlineAction action = (ProtoCodec.UpdateTableInlineAction)
          records.get(records.size() - 1).actions().get(0);
      assertThat(action.deltaBytes).isNotNull();
      assertThat(action.pinned).isTrue();
      assertThat(InlineDeltaCodec.decodeDelta(action.deltaBytes).updates)
          .hasAtLeastOneElementOfType(InlineDeltaCodec.SetCurrentSchemaUpdate.class)
          .hasAtLeastOneElementOfType(InlineDeltaCodec.SetDefaultSpecUpdate.class)
          .hasAtLeastOneElementOfType(InlineDeltaCodec.SetDefaultSortOrderUpdate.class);
    }
  }

  /**
   * Bug 82: an expiry in the same table transaction as commits left a manifest of the expired
   * snapshot in an inline-ML table's pool, though no list named it any more. Replay dropped the
   * expired snapshot's list and collected the pool as it met the expiry, while a new snapshot's
   * list was still its parent's as it was when the snapshot was added, which named the manifest;
   * the list was settled after the whole delta, without it. A leak, not a misread (a load resolves
   * only listed paths), but one no later commit collects. Replay now drops a delta's removed
   * snapshots once its new snapshots' lists are settled. The rebase oracle found it, by the
   * checkpoint check of every write (CheckpointRoundTrip.malformedLists).
   */
  @Nested
  class ExpiryInATransactionCollectsThePool {
    private final TableIdentifier id = TableIdentifier.of("ns", "t");

    @ParameterizedTest
    @EnumSource(names = {"APPEND_ML", "CAS_ML", "COMPACT_ML"})
    void anExpiryBesideCommitsLeavesNoManifestNoListNames(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      // Unpaged whatever the suite's paging: the test counts every snapshot's list inline
      LogCatalog catalog = mode.catalog(io, "mem:///w", "c",
          Map.of(LogCatalogProperties.SNAPSHOT_BLOCK, "0"));
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.createTable(id, intSchema);
      table.newFastAppend().appendFile(file("f1")).commit();

      // The delete rewrites the first snapshot's manifest; the append drops the rewritten one, all
      // deletes; the expiry removes the first snapshot, whose manifest no list names after it
      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.newDelete().deleteFile("mem:///data/f1.parquet").commit();
      txn.newFastAppend().appendFile(file("f2")).commit();
      txn.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(2)
          .cleanExpiredFiles(false).commit();
      txn.commitTransaction();

      CatalogState state = CatalogTestSupport.log(io, "mem:///w/catalog-c").read().state();
      int tableId = state.tableId(id);
      assertThat(state.snapshotManifests(tableId)).as(mode.name()).hasSize(2);
      assertThat(CheckpointRoundTrip.malformedLists(state)).as(mode.name()).isNull();
    }
  }

  /**
   * Bug 83: a lazy load's metadata held the read it was made from. The supplier of every snapshot
   * (LogCatalog's lazy loads, SNAPSHOT_PAGING.md) called the loading operations' methods and,
   * since 7fba41f, the read's state, so it held both, and the operations held their last read: a
   * replica, the catalog object's bytes and state. The metadata is kept on the version's
   * InlineTable, which later states share while the table is unchanged, so an unchanged table's
   * metadata held an old read, whose other tables' kept metadata held older ones in turn.
   * catalog-bench's e3-sp found it: 95 replicas live in 8 clients at 1,000 snapshots, live heap
   * 1.5-3x e3-d20's, and an OutOfMemoryError at 7,200 unpaged snapshots, where a read is
   * about 30 MB. The supplier is now made by a static method from what it needs.
   */
  @Nested
  class LazyLoadsHoldNoRead {
    private final TableIdentifier a = TableIdentifier.of("ns", "a");
    private final TableIdentifier b = TableIdentifier.of("ns", "b");

    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "APPEND_ML", "COMPACT_TM", "COMPACT_ML"})
    void anUnchangedTableHoldsNeitherTheReadNorTheOperationsThatLoadedIt(LocalCatalogMode mode)
        throws InterruptedException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog writer = mode.catalog(io, "mem:///w", "c", Map.of());
      writer.createNamespace(Namespace.of("ns"));
      writer.createTable(a, intSchema).newFastAppend().appendFile(file("a0")).commit();
      writer.createTable(b, intSchema).newFastAppend().appendFile(file("b0")).commit();
      // Two snapshots, so that a load holds the current one and a supplier of both
      writer.loadTable(b).newFastAppend().appendFile(file("b1")).commit();

      // The reader's load is the first of b's version in its catalog: the metadata it makes is
      // kept on the version
      LogCatalog reader = mode.catalog(io, "mem:///w", "c", Map.of());
      List<java.lang.ref.WeakReference<Object>> loadedBy = load(reader);
      // The writer commits to a, and the reader reads past those commits, its later states
      // sharing b's version (in an append mode, where a read folds the new records onto the last)
      for (int i = 1; i <= 3; i++) {
        writer.loadTable(a).newFastAppend().appendFile(file("a" + i)).commit();
        assertThat(reader.loadTable(a).currentSnapshot()).isNotNull();
      }
      // A load of b's version reuses the kept metadata (asking it for every snapshot, which
      // spends its supplier, would hide what the supplier holds)
      Table again = reader.loadTable(b);
      assertThat(again.currentSnapshot()).isNotNull();

      for (int i = 0; i < 50 && loadedBy.stream().anyMatch(ref -> ref.get() != null); i++) {
        System.gc();
        Thread.sleep(20);
      }
      assertThat(loadedBy).as(mode.name()).allMatch(ref -> ref.get() == null);
    }

    /** Loads b, and returns weakly the operations that loaded it, their read and its state. */
    private List<java.lang.ref.WeakReference<Object>> load(LogCatalog catalog) {
      Table table = catalog.loadTable(b);
      assertThat(table.currentSnapshot()).isNotNull();
      LogCatalog.FileIOTableOperations ops = (LogCatalog.FileIOTableOperations)
          ((org.apache.iceberg.HasTableOperations) table).operations();
      Replica<CatalogState> read = ops.lastRead();
      return List.of(
          new java.lang.ref.WeakReference<>(ops),
          new java.lang.ref.WeakReference<>(read),
          new java.lang.ref.WeakReference<>(read.state()));
    }
  }

  /**
   * Bug 171: a paged table's metadata held the operations that loaded it. A load of a table with
   * sealed blocks gives its metadata the form of its snapshots that a copy of the table ships to a
   * worker (PagedSnapshots), whose supplier held the loading operations' FileIO, to read the
   * pages there and serve their manifests' content. That FileIO holds the operations (what it
   * asks whether the catalog's newest read still reaches a manifest is made by them), and they
   * their last read: a replica, the catalog object's bytes and state. As in Bug 83, the metadata
   * is kept on the version's InlineTable, which later states share while the table is unchanged,
   * so an unchanged paged table's metadata held an old read, whose other tables' kept metadata
   * held older ones in turn, past the catalog's budget for decoded forms, which weighs none of
   * it. Bug 83's test reads no sealed table, and the test JVM's budget of 0 drops each load's
   * metadata. catalog-bench's im2-window found it: every run at block 64 and window 256 with
   * manifests' content on S3 Express ran out of a 12 GiB heap, where 502 replicas were live in 28
   * clients, 5.1 GB of the 9.3 GB live held through these suppliers alone. The supplier now holds
   * the catalog's FileIO and the table's index of its pages, which every FileIO of the table
   * serves from, a shipped copy's too.
   */
  @Nested
  class PagedLoadsHoldNoOperations {
    private final TableIdentifier a = TableIdentifier.of("ns", "a");
    private final TableIdentifier b = TableIdentifier.of("ns", "b");

    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "APPEND_ML", "MEMLOG_ML", "COMPACT_ML"})
    void anUnchangedPagedTableHoldsNeitherTheReadNorTheOperationsThatLoadedIt(
        LocalCatalogMode mode) throws InterruptedException {
      Map<String, String> properties = paged(Map.of());
      LogCatalog writer = writeTables(mode, properties);

      // The reader's load is the first of b's version in its catalog: the metadata it makes is
      // kept on the version
      LogCatalog reader = mode.catalog(io, "mem:///w", "c", properties);
      List<java.lang.ref.WeakReference<Object>> loadedBy = load(reader);
      CatalogState read = reader.log().newest().state();
      assertThat(read.sealedBlocks(read.tableId(b))).as("b's sealed blocks").isNotEmpty();
      read = null;
      // The writer commits to a, and the reader reads past those commits, its later states
      // sharing b's version (where a read folds the new records onto the last)
      for (int i = 1; i <= 3; i++) {
        writer.loadTable(a).newFastAppend().appendFile(file("a" + i)).commit();
        assertThat(reader.loadTable(a).currentSnapshot()).isNotNull();
      }
      // A load of b's version reuses the kept metadata
      Table again = reader.loadTable(b);
      assertThat(again.currentSnapshot()).isNotNull();

      for (int i = 0; i < 50 && loadedBy.stream().anyMatch(ref -> ref.get() != null); i++) {
        System.gc();
        Thread.sleep(20);
      }
      assertThat(loadedBy).as(mode.name()).allMatch(ref -> ref.get() == null);
    }

    /**
     * A copy of a later load, which reuses the metadata the first load made, shipped before its
     * history is read, reads each sealed snapshot's manifests, whose content the catalog holds and
     * no file has, where it is shipped: the pages its history reads there join the index its
     * FileIO serves from.
     */
    @ParameterizedTest
    @ValueSource(strings = {"java", "kryo"})
    void aCopyOfALaterLoadReadsItsSealedManifestsWhereItIsShipped(String serializer)
        throws Exception {
      Map<String, String> properties =
          paged(Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "true"));
      writeTables(LocalCatalogMode.APPEND_ML, properties);
      LogCatalog reader = LocalCatalogMode.APPEND_ML.catalog(io, "mem:///w", "c", properties);
      assertThat(reader.loadTable(b).currentSnapshot()).isNotNull();
      Table copy = org.apache.iceberg.SerializableTable.copyOf(reader.loadTable(b));
      Table shipped = serializer.equals("kryo")
          ? TestSerializableInlineTable.kryoRoundTrip(copy)
          : org.apache.iceberg.TestHelpers.roundTripSerialize(copy);

      Table driver =
          LocalCatalogMode.APPEND_ML.catalog(io, "mem:///w", "c", properties).loadTable(b);
      Map<Long, List<String>> expected = new HashMap<>();
      for (org.apache.iceberg.Snapshot snapshot : driver.snapshots()) {
        expected.put(snapshot.snapshotId(), added(snapshot, driver.io()));
      }
      Map<Long, List<String>> read = new HashMap<>();
      for (org.apache.iceberg.Snapshot snapshot : shipped.snapshots()) {
        read.put(snapshot.snapshotId(), added(snapshot, shipped.io()));
      }
      assertThat(read).as(serializer).hasSize(8).isEqualTo(expected);
    }

    /** {@code extra}, in a catalog paged in blocks of 2 behind a window of 2, with no bound. */
    private Map<String, String> paged(Map<String, String> extra) {
      // No bound on decoded forms: a catalog keeps the tables it reads decoded, as one within its
      // budget does
      Map<String, String> properties = new HashMap<>(extra);
      properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, "2");
      properties.put(LogCatalogProperties.SNAPSHOT_WINDOW, "2");
      properties.put(LogCatalogProperties.DECODED_BUDGET, "-1");
      return properties;
    }

    /** Tables a, of one snapshot, and b, of 8, whose first blocks seal; returns the writer. */
    private LogCatalog writeTables(LocalCatalogMode mode, Map<String, String> properties) {
      LogCatalog writer = mode.catalog(io, "mem:///w", "c", properties);
      writer.createNamespace(Namespace.of("ns"));
      writer.createTable(a, intSchema).newFastAppend().appendFile(file("a0")).commit();
      writer.createTable(b, intSchema).newFastAppend().appendFile(file("b0")).commit();
      for (int i = 1; i < 8; i++) {
        writer.loadTable(b).newFastAppend().appendFile(file("b" + i)).commit();
      }
      return writer;
    }

    /** The data files {@code snapshot} added, read through {@code fileIO}. */
    private List<String> added(org.apache.iceberg.Snapshot snapshot, FileIO fileIO) {
      List<String> files = new ArrayList<>();
      for (org.apache.iceberg.DataFile file : snapshot.addedDataFiles(fileIO)) {
        files.add(file.location());
      }
      return files;
    }

    /** Loads b, and returns weakly the operations that loaded it, their read and its state. */
    private List<java.lang.ref.WeakReference<Object>> load(LogCatalog catalog) {
      Table table = catalog.loadTable(b);
      assertThat(table.currentSnapshot()).isNotNull();
      LogCatalog.FileIOTableOperations ops = (LogCatalog.FileIOTableOperations)
          ((org.apache.iceberg.HasTableOperations) table).operations();
      Replica<CatalogState> read = ops.lastRead();
      return List.of(
          new java.lang.ref.WeakReference<>(ops),
          new java.lang.ref.WeakReference<>(read),
          new java.lang.ref.WeakReference<>(read.state()));
    }
  }

  /**
   * Bug 84: a lazy InlineSnapshot held its load's manifest pool until its list was first used. A
   * catalog keeps the InlineSnapshots its loads made, per table, for later loads to reuse; one
   * made lazily (SNAPSHOT_PAGING.md "Loads") made its list from the pool of the state it was loaded
   * from, which it held until then, and an old snapshot's list is seldom used. A lazy load wraps
   * only its refs' targets, so nothing dropped the rest: in a CAS mode, where a read decodes the
   * catalog anew, each kept InlineSnapshot held the whole pool of the decode that made it, and in
   * an append mode an older version of the pool. catalog-bench's e3-sp2 found it: live heap 2-4x
   * e3-d20's at 1,000 snapshots on S3 Standard (CAS only), 613k decoded manifests live in 8
   * clients of 10 tables. A load now drops what earlier loads made from lists its state no longer
   * holds, and moves the unused rest onto its state's pool; a made list holds no pool.
   */
  @Nested
  class LazyListsHoldOnlyTheirStatesPool {
    private final TableIdentifier a = TableIdentifier.of("ns", "a");

    @ParameterizedTest
    @EnumSource(names = {"APPEND_ML", "CAS_ML", "COMPACT_ML", "MEMLOG_ML"})
    void aLaterLoadReleasesThePoolOfUnusedLists(LocalCatalogMode mode)
        throws InterruptedException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog writer = mode.catalog(io, "mem:///w", "c", Map.of());
      writer.createNamespace(Namespace.of("ns"));
      writer.createTable(a, intSchema).newFastAppend().appendFile(file("a0")).commit();
      for (int i = 1; i <= 3; i++) {
        writer.loadTable(a).newFastAppend().appendFile(file("a" + i)).commit();
      }

      // The reader asks for every snapshot, as a commit's delta does: its catalog keeps an
      // InlineSnapshot for each, their lists not made
      LogCatalog reader = mode.catalog(io, "mem:///w", "c", Map.of());
      java.lang.ref.WeakReference<Object> pool = everySnapshot(reader);
      // Later versions of the table, which the reader loads: each load wraps only the current
      // snapshot
      for (int i = 4; i <= 6; i++) {
        writer.loadTable(a).newFastAppend().appendFile(file("a" + i)).commit();
        assertThat(reader.loadTable(a).currentSnapshot()).isNotNull();
      }

      for (int i = 0; i < 50 && pool.get() != null; i++) {
        System.gc();
        Thread.sleep(20);
      }
      assertThat(pool.get()).as(mode.name()).isNull();
      // The InlineSnapshots kept from the first load still read their lists
      Table table = reader.loadTable(a);
      assertThat(table.snapshots()).hasSize(7);
      for (org.apache.iceberg.Snapshot snapshot : table.snapshots()) {
        assertThat(snapshot.allManifests(table.io()))
            .as(mode.name())
            .hasSize((int) (snapshot.sequenceNumber()));
      }
    }

    /** Loads every snapshot of a, and returns weakly the pool of the state they were made from. */
    private java.lang.ref.WeakReference<Object> everySnapshot(LogCatalog catalog) {
      Table table = catalog.loadTable(a);
      assertThat(table.snapshots()).hasSize(4);
      LogCatalog.FileIOTableOperations ops = (LogCatalog.FileIOTableOperations)
          ((org.apache.iceberg.HasTableOperations) table).operations();
      CatalogState state = ops.lastRead().state();
      return new java.lang.ref.WeakReference<>(state.manifestPool(state.tableId(a)));
    }
  }

  /**
   * Bug 85: the checkpoint memo kept a table's decode past its row. The memo (CheckpointMemo, R0.2)
   * was a WeakHashMap keyed by a table's row, whose value held what the encoding is a function of:
   * the table's InlineTable, pool and lists. A weak key in the old generation is cleared only by an
   * old-generation collection, which still marks the value live, and the entry goes only at the
   * map's next access: so each row's InlineTable, pool and lists outlived the row by an
   * old-generation cycle or more, and every collection between counted them live. In a CAS mode,
   * where every commit encodes the catalog and every read decodes it anew, so that every state has
   * rows of its own, every state's tables were kept for as long.
   * catalog-bench's e3-sp2 found it: live heap at a run's end 2-4x e3-d20's at 1,000 snapshots on
   * S3 Standard (CAS only) in a 12 GB heap; its configuration run locally held 1,885 memo entries
   * for 80 live rows. An entry is now kept on its row, and goes with it.
   */
  @Nested
  class MemoGoesWithItsRow {
    private final TableIdentifier a = TableIdentifier.of("ns", "a");

    @ParameterizedTest
    @EnumSource(names = {"CAS_TM", "CAS_ML"})
    void anEncodedTableIsCollectedWithTheStateThatHeldIt(LocalCatalogMode mode)
        throws InterruptedException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog writer = mode.catalog(io, "mem:///w", "c", Map.of());
      writer.createNamespace(Namespace.of("ns"));
      writer.createTable(a, intSchema);
      // Each commit writes a checkpoint, whose encode records a's encoding beside its row
      java.lang.ref.WeakReference<Object> encoded = commit(writer, "a0");
      // The next commit makes a new version of a, with a new row: the last the memo sees
      assertThat(commit(writer, "a1").get()).isNotNull();

      for (int i = 0; i < 50 && encoded.get() != null; i++) {
        System.gc();
        Thread.sleep(20);
      }
      assertThat(encoded.get()).as(mode.name()).isNull();
    }

    /** Appends to a, and returns weakly its InlineTable in the state the commit landed. */
    private java.lang.ref.WeakReference<Object> commit(LogCatalog catalog, String file) {
      Table table = catalog.loadTable(a);
      table.newFastAppend().appendFile(file(file)).commit();
      LogCatalog.FileIOTableOperations ops = (LogCatalog.FileIOTableOperations)
          ((org.apache.iceberg.HasTableOperations) table).operations();
      CatalogState state = ops.lastRead().state();
      InlineTable inline = state.inlineTable(state.tableId(a));
      assertThat(inline).isNotNull();
      assertThat(catalog.log().checkpointMemo().misses()).isPositive();
      return new java.lang.ref.WeakReference<>(inline);
    }
  }

  /** A store that runs what {@link #before} holds, once, before the next read of a metadata file. */
  static class BeforeMetadataRead extends InMemoryAtomicFileIO {
    final java.util.concurrent.atomic.AtomicReference<Runnable> before =
        new java.util.concurrent.atomic.AtomicReference<>();

    @Override
    public org.apache.iceberg.io.InputFile newInputFile(String location) {
      if (location.endsWith(".metadata.json")) {
        Runnable run = before.getAndSet(null);
        if (run != null) {
          run.run();
        }
      }
      return super.newInputFile(location);
    }
  }

  /**
   * Bug 86: a load that read the catalog before a drop with purge reported the drop as a missing
   * file. The load read the catalog, which named the table's metadata file; a drop with purge then
   * landed and deleted the table's files; the load's read of the file threw NotFoundException,
   * which Iceberg's operations do not retry, and the caller got a lost file for a dropped table. A
   * commit that deletes old metadata files (write.metadata.delete-after-commit.enabled) does the
   * same to a load that read the catalog before it. The fault fuzzer found it in round az-r0: with
   * reads bound at open, a reader preempted between opening the catalog and reading it reads the
   * version before the drop. A load whose pointer's metadata file is missing now reads the catalog
   * again: a table dropped is NoSuchTableException, a pointer moved on loads the file it names, and
   * only a file the catalog still names is NotFoundException. Iceberg's own refresh did the same:
   * C29 (load racing a purge), fixed on the fork's core-fixes.
   */
  @Nested
  class LoadRacingAPurge {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final BeforeMetadataRead io = new BeforeMetadataRead();
    private final java.util.concurrent.atomic.AtomicReference<Runnable> beforeMetadataRead =
        io.before;

    private LogCatalog catalog(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c", Map.of());
    }

    private void create(LocalCatalogMode mode, Map<String, String> properties) {
      LogCatalog writer = catalog(mode);
      writer.createNamespace(Namespace.of("ns"));
      writer.buildTable(t, intSchema).withProperties(properties).create();
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT", "MEMLOG"})
    void aLoadFindsTheTableDropped(LocalCatalogMode mode) {
      create(mode, Map.of());
      LogCatalog reader = catalog(mode);
      beforeMetadataRead.set(() -> catalog(mode).dropTable(t, true));

      assertThatThrownBy(() -> reader.loadTable(t)).isInstanceOf(NoSuchTableException.class);
      assertThat(beforeMetadataRead.get()).isNull();
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT", "MEMLOG"})
    void aRefreshFindsTheTableDropped(LocalCatalogMode mode) {
      create(mode, Map.of());
      Table handle = catalog(mode).loadTable(t);
      catalog(mode).loadTable(t).newFastAppend().appendFile(file("a")).commit();
      beforeMetadataRead.set(() -> catalog(mode).dropTable(t, true));

      assertThatThrownBy(handle::refresh).isInstanceOf(NoSuchTableException.class);
      assertThat(beforeMetadataRead.get()).isNull();
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT", "MEMLOG"})
    void aLoadFollowsThePointerOn(LocalCatalogMode mode) {
      create(mode, Map.of(
          org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
          org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"));
      LogCatalog reader = catalog(mode);
      // Two commits: the second deletes the file the reader's read names
      beforeMetadataRead.set(() -> {
        LogCatalog writer = catalog(mode);
        writer.loadTable(t).newFastAppend().appendFile(file("a")).commit();
        writer.loadTable(t).newFastAppend().appendFile(file("b")).commit();
      });

      Table table = reader.loadTable(t);
      assertThat(beforeMetadataRead.get()).isNull();
      assertThat(table.snapshots()).hasSize(2);
      assertThat(((org.apache.iceberg.HasTableOperations) table).operations().current()
              .metadataFileLocation())
          .isEqualTo(((org.apache.iceberg.HasTableOperations) catalog(mode).loadTable(t))
              .operations().current().metadataFileLocation());
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT", "MEMLOG"})
    void aFileTheCatalogStillNamesIsLost(LocalCatalogMode mode) {
      create(mode, Map.of());
      String file = ((org.apache.iceberg.HasTableOperations) catalog(mode).loadTable(t))
          .operations().current().metadataFileLocation();
      io.deleteFile(file);

      assertThatThrownBy(() -> catalog(mode).loadTable(t))
          .isInstanceOf(org.apache.iceberg.exceptions.NotFoundException.class)
          .hasMessageContaining(file);
    }
  }

  /**
   * Bug 87: an operation that loads a table from the read it stages on reported a drop with purge
   * that landed after the read as a missing file. A drop with purge loads the version it drops, a
   * reinline the table it restates, and a catalog transaction's commit each table it validates, all
   * from the read the record is staged on; a drop with purge landing between the read and the load
   * deleted the metadata file the read named, and the operation threw NotFoundException. Each now
   * tells a superseded file from a lost one as a load does (Bug 86) and goes on as for any change
   * since its read: the drop and the reinline read again, and the transaction fails.
   */
  @Nested
  class StagedReadRacingAPurge {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final BeforeMetadataRead io = new BeforeMetadataRead();

    private LogCatalog catalog(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c", Map.of());
    }

    private void create(LocalCatalogMode mode) {
      LogCatalog writer = catalog(mode);
      writer.createNamespace(Namespace.of("ns"));
      writer.createTable(t, intSchema).newFastAppend().appendFile(file("a")).commit();
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT", "MEMLOG"})
    void aPurgeFindsTheTableDropped(LocalCatalogMode mode) {
      create(mode);
      LogCatalog dropper = catalog(mode);
      io.before.set(() -> assertThat(catalog(mode).dropTable(t, true)).isTrue());

      assertThat(dropper.dropTable(t, true)).isFalse();
      assertThat(io.before.get()).isNull();
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "CAS_TM", "COMPACT_TM", "MEMLOG_TM"})
    void aReinlineFindsTheTableDropped(LocalCatalogMode mode) {
      LogCatalog writer = mode.catalog(io, "mem:///warehouse", "c",
          Map.of("fileio.catalog.inline.max.update.size", "1"));
      writer.createNamespace(Namespace.of("ns"));
      writer.createTable(t, intSchema);
      LogCatalog reinliner = catalog(mode);
      io.before.set(() -> assertThat(catalog(mode).dropTable(t, true)).isTrue());

      assertThatThrownBy(() -> reinliner.reinline(t)).isInstanceOf(NoSuchTableException.class);
      assertThat(io.before.get()).isNull();
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT", "MEMLOG"})
    void aTransactionFindsTheTableDropped(LocalCatalogMode mode) {
      create(mode);
      org.apache.iceberg.catalog.CatalogTransaction txn = catalog(mode).createTransaction(
          org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(t).newFastAppend().appendFile(file("b")).commit();
      io.before.set(() -> assertThat(catalog(mode).dropTable(t, true)).isTrue());

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(NoSuchTableException.class);
      assertThat(io.before.get()).isNull();
    }
  }

  /**
   * Bug 88: a drop with purge of a table whose metadata file is lost failed with
   * NotFoundException, and the table could not be dropped. Iceberg's metastores (JDBC, Hive, Glue,
   * DynamoDB) drop such a table without purging it, on purpose (apache/iceberg#5510, after users
   * could not drop one: #7258, #12016); LogCatalog's drop loaded the version it purges and threw.
   * Found by a search of upstream's record for Bug 86 (load racing a purge). A drop with purge
   * whose table's file is lost now drops the table, and leaves its files.
   */
  @Nested
  class PurgeOfATableWithALostMetadataFile {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT", "MEMLOG"})
    void dropsTheTableWithoutPurgingIt(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.createTable(t, intSchema);
      table.newFastAppend().appendFile(file("a")).commit();
      String lost = ((org.apache.iceberg.HasTableOperations) catalog.loadTable(t))
          .operations().current().metadataFileLocation();
      io.deleteFile(lost);

      assertThat(catalog.dropTable(t, true)).isTrue();
      assertThat(catalog.tableExists(t)).isFalse();
      assertThat(catalog.dropTable(t, true)).isFalse();
    }
  }

  /**
   * Bug 92 (create's handle lost a drop): a commit reads back the log through its write, and on a
   * shared log (or the segmented log on Azure) that read goes on to the log's end. A create's
   * table operations took the replica it landed in, and found the table missing from it, dropped
   * by another writer just after the create landed: they took that for a table not yet created,
   * held no metadata, and turned refreshes off, so every later use of the create's handle failed
   * with a NullPointerException where a dropped table's is NoSuchTableException. Found by the race
   * fuzzer's racer just after A's write landed (a drop of the table A created).
   */
  @Nested
  class ATableDroppedJustAfterItsCreateLanded {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");

    @ParameterizedTest
    @EnumSource(names = {"MEMLOG", "MEMLOG_TM", "MEMLOG_ML"})
    void isDroppedToTheCreatesHandle(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      org.intentlog.memory.InMemorySharedLog log =
          LocalCatalogMode.sharedLog(io, "mem:///warehouse/catalog-c");
      boolean[] raced = {false};
      log.intercept(new org.intentlog.memory.InMemorySharedLog.Interceptor() {
        @Override
        public org.intentlog.memory.InMemorySharedLog.ReadShape beforeRead(
            org.intentlog.memory.InMemorySharedLog.Request request) {
          if (request == org.intentlog.memory.InMemorySharedLog.Request.READ_THROUGH
              && !raced[0]) {
            raced[0] = true;
            assertThat(other.dropTable(t, false)).isTrue();
          }
          return org.intentlog.memory.InMemorySharedLog.ReadShape.NORMAL;
        }
      });
      Table table;
      try {
        table = catalog.createTable(t, intSchema);
      } finally {
        log.intercept(null);
      }
      assertThat(raced[0]).as("the drop landed just after the create").isTrue();

      assertThatThrownBy(() -> table.newFastAppend().appendFile(file("a")).commit())
          .isInstanceOf(NoSuchTableException.class);
      assertThatThrownBy(table::refresh).isInstanceOf(NoSuchTableException.class);
      assertThat(catalog.tableExists(t)).isFalse();
    }
  }

  /**
   * A table of 12 fast appends in a catalog that pages at B = 2, W = 1, then compacted: its old
   * snapshots are in sealed blocks, whose pages are stored. Returns its table id.
   */
  private int pagedTable(LogCatalog catalog, TableIdentifier t) {
    catalog.createNamespace(t.namespace());
    Table table = catalog.createTable(t, intSchema);
    for (int i = 0; i < 12; i++) {
      table.newFastAppend().appendFile(file("p" + i)).commit();
    }
    try {
      catalog.log().compact(); // stores the pages
    } catch (UnsupportedOperationException e) {
      // a log that replaces itself compacted at each commit
    }
    int tblId = catalog.log().read().state().tableId(t);
    assertThat(catalog.log().read().state().sealedBlocks(tblId)).isNotEmpty();
    assertThat(snapshotPages(catalog, tblId)).isNotEmpty();
    return tblId;
  }

  private static List<String> snapshotPages(LogCatalog catalog, int tblId) {
    List<String> pages = new ArrayList<>();
    for (String name : catalog.log().pages().list()) {
      if (name.startsWith("snap." + tblId + ".")) {
        pages.add(name);
      }
    }
    return pages;
  }

  private static final Map<String, String> PAGED = Map.of(
      LogCatalogProperties.SNAPSHOT_BLOCK, "2", LogCatalogProperties.SNAPSHOT_WINDOW, "1");

  /**
   * The manifests of {@code table} whose content {@code catalog} holds (docs/INLINE_MANIFESTS.md):
   * not files, until a write of the table to a metadata file writes them. Their names are their
   * own, which every writer exporting them shares, so a failed attempt leaves them, as pages.
   */
  private static Set<String> without(Set<String> files, Set<String> held) {
    Set<String> rest = new HashSet<>(files);
    rest.removeAll(held);
    return rest;
  }

  private static Set<String> heldManifests(LogCatalog catalog, TableIdentifier table) {
    CatalogState state = catalog.log().read().state();
    Set<String> held = new HashSet<>();
    for (ManifestFile manifest : state.manifestPool(state.tableId(table)).values()) {
      if (InlineManifests.contentOf(manifest) != null) {
        held.add(manifest.path());
      }
    }
    return held;
  }

  /**
   * Bug 93 (dropped table's history not found): a load holds an inline table's snapshots lazily,
   * those of its sealed blocks in pages, and once the table is dropped a compaction collects them
   * (SNAPSHOT_PAGING.md, "Page GC"). A handle loaded before the drop that then read its history
   * failed with the page's NotFoundException, where every other use of a dropped table's handle (a
   * commit, a refresh: Bug 92) and a REST catalog's lazy load (its supplier loads the table again)
   * fail with NoSuchTableException. Found by the fault fuzzer at B = 2, W = 1 (round p12-r0p): an
   * expiry choosing its cutoff from its writer's handle to a table another writer had dropped.
   */
  @Nested
  class AStaleHandleOfADroppedPagedTable {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");

    @ParameterizedTest
    @EnumSource(names = {"CAS_TM", "CAS_ML"})
    void readsItsHistoryAsNoSuchTable(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", PAGED);
      int tblId = pagedTable(catalog, t);
      Table stale = mode.catalog(io, "mem:///warehouse", "c", PAGED).loadTable(t);
      long oldest = Iterables.getFirst(catalog.loadTable(t).snapshots(), null).snapshotId();

      assertThat(catalog.dropTable(t, false)).isTrue();
      catalog.createTable(TableIdentifier.of("ns", "other"), intSchema); // a root without t
      assertThat(snapshotPages(catalog, tblId)).isEmpty();

      assertThatThrownBy(stale::snapshots).isInstanceOf(NoSuchTableException.class);
      assertThatThrownBy(() -> stale.snapshot(oldest)).isInstanceOf(NoSuchTableException.class);
      assertThatThrownBy(() -> stale.expireSnapshots().expireOlderThan(Long.MAX_VALUE).commit())
          .isInstanceOf(NoSuchTableException.class);
    }
  }

  /**
   * Bug 94 (purge leaks a paged table): a purge loaded the version it drops lazily, landed the
   * drop, and only then read the version's history to delete its files. A compaction that lands
   * after the drop (its own writer's, compacting after the commit, or another writer's) deletes the
   * pages of the table's sealed blocks (SNAPSHOT_PAGING.md, "Page GC"), so that read failed, as Bug
   * 93's did, and the purge deleted nothing: it logged that it could not delete all of the table's
   * files and left every manifest and list. Found in the fault fuzzer's logs at B = 2, W = 1
   * (rounds p11-r3p and p12-r0p, as warnings) while finding Bug 93.
   */
  @Nested
  class APurgeOfAPagedTable {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");

    @ParameterizedTest
    @EnumSource(names = {"MEMLOG_TM", "MEMLOG_ML"})
    void deletesTheFilesOfItsSealedSnapshots(LocalCatalogMode mode) throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      // the lists' and manifests' files, which inline manifests would not have: a purge of those
      // is TestInlineManifestContent's
      Map<String, String> asFiles = new HashMap<>(PAGED);
      asFiles.put(LogCatalog.INLINE_MANIFEST_CONTENT, "false");
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", asFiles);
      int tblId = pagedTable(catalog, t);
      Set<String> files = new HashSet<>();
      for (org.apache.iceberg.Snapshot snapshot : catalog.loadTable(t).snapshots()) {
        String list = snapshot.manifestListLocation();
        if (list != null && !list.startsWith("inline://")) {
          files.add(list);
        }
        for (ManifestFile manifest : snapshot.allManifests(io)) {
          files.add(manifest.path());
        }
      }
      assertThat(files).hasSizeGreaterThanOrEqualTo(12)
          .allMatch(file -> io.newInputFile(file).exists());

      // A writer that has not read the table's history drops it, and another compacts just after
      // the drop lands, before the purge reads the history
      LogCatalog dropping = mode.catalog(io, "mem:///warehouse", "c", asFiles);
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", asFiles);
      org.intentlog.memory.InMemorySharedLog log =
          LocalCatalogMode.sharedLog(io, "mem:///warehouse/catalog-c");
      boolean[] compacted = {false};
      log.intercept(new org.intentlog.memory.InMemorySharedLog.Interceptor() {
        @Override
        public org.intentlog.memory.InMemorySharedLog.ReadShape beforeRead(
            org.intentlog.memory.InMemorySharedLog.Request request) {
          if (request == org.intentlog.memory.InMemorySharedLog.Request.READ_THROUGH
              && !compacted[0]) {
            compacted[0] = true;
            other.log().compact();
          }
          return org.intentlog.memory.InMemorySharedLog.ReadShape.NORMAL;
        }
      });
      try {
        assertThat(dropping.dropTable(t, true)).isTrue();
      } finally {
        log.intercept(null);
      }
      assertThat(compacted[0]).as("a compaction landed just after the drop").isTrue();
      assertThat(snapshotPages(catalog, tblId)).isEmpty();
      assertThat(files).noneMatch(file -> io.newInputFile(file).exists());
    }
  }

  /**
   * Bug 95 (failed refresh, then lost update): a table's operations stage a commit on the read
   * they last loaded the table from. A refresh took a new read before loading the table from it,
   * so one that failed in the load (the new metadata file unreadable; the table dropped and
   * another created under its name, whose UUID does not match) left the handle's metadata at the
   * old version and its read at the new one. A commit that does not refresh first (a schema
   * update) was then staged on the new version with the old metadata, and landed: it dropped the
   * other writer's commit, or replaced the new table with the old one's metadata. Another
   * thread's refresh between a commit's check of its base and its staging did the same. Found by
   * the 2026-11-17 design review.
   */
  @Nested
  class ACommitAfterAFailedRefresh {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");

    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG"})
    void failsWhenTheRefreshCouldNotReadTheNewMetadata(LocalCatalogMode mode) throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      catalog.createTable(t, intSchema);
      Table stale = catalog.loadTable(t);
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      other.loadTable(t).updateProperties().set("k", "v").commit();
      String newer = ((org.apache.iceberg.HasTableOperations) other.loadTable(t))
          .operations().current().metadataFileLocation();
      byte[] saved = io.bytes(newer);
      io.deleteFile(newer);
      assertThatThrownBy(stale::refresh)
          .isInstanceOf(org.apache.iceberg.exceptions.NotFoundException.class);
      try (PositionOutputStream out = io.newOutputFile(newer).createOrOverwrite()) {
        out.write(saved);
      }

      assertThatThrownBy(
              () -> stale.updateSchema().addColumn("c", Types.IntegerType.get()).commit())
          .isInstanceOf(CommitFailedException.class);
      Table now = mode.catalog(io, "mem:///warehouse", "c", Map.of()).loadTable(t);
      assertThat(now.properties()).containsEntry("k", "v");
      assertThat(now.schema().findField("c")).isNull();
      stale.refresh();
      stale.updateSchema().addColumn("c", Types.IntegerType.get()).commit();
      now = mode.catalog(io, "mem:///warehouse", "c", Map.of()).loadTable(t);
      assertThat(now.properties()).containsEntry("k", "v");
      assertThat(now.schema().findField("c")).isNotNull();
    }

    @ParameterizedTest
    @EnumSource(names = {"CAS", "CAS_TM", "MEMLOG_ML"})
    void failsWhenTheTableWasReplacedByAnotherOfItsName(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      catalog.createTable(t, intSchema);
      Table stale = catalog.loadTable(t);
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      assertThat(other.dropTable(t, false)).isTrue();
      Table successor = other.createTable(t, intSchema);
      successor.newFastAppend().appendFile(file("s")).commit();
      String uuid = successor.uuid().toString();
      assertThatThrownBy(stale::refresh)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Table UUID does not match");

      assertThatThrownBy(
              () -> stale.updateSchema().addColumn("c", Types.IntegerType.get()).commit())
          .isInstanceOf(CommitFailedException.class);
      Table now = mode.catalog(io, "mem:///warehouse", "c", Map.of()).loadTable(t);
      assertThat(now.uuid().toString()).isEqualTo(uuid);
      assertThat(now.currentSnapshot()).isNotNull();
      assertThat(now.schema().findField("c")).isNull();
    }
  }

  /**
   * Bug 96 (transaction purge fails its commit): a catalog transaction that drops a table with
   * purge deleted the table's files after its record landed, reading the table's history only
   * then and with nothing to catch a failure. A compaction that landed after the record (its
   * writer's, compacting after the commit, or another writer's) collected the table's pages, so
   * the read failed (as Bug 94's did in dropTable), and the failure came out of the landed
   * transaction: BaseCatalogTransaction reported it failed, though its changes had all landed,
   * and the purge left every file. An unreadable manifest list of a pointer table did the same.
   * The transaction now reads the history before it commits, and a purge after the commit logs
   * what it cannot do, as dropTable's does (design.md I10). Found by the 2026-11-17 design review
   * (three reviewers).
   */
  @Nested
  class ATransactionThatPurgesATable {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final TableIdentifier u = TableIdentifier.of("ns", "u");

    @ParameterizedTest
    @EnumSource(names = {"MEMLOG_TM", "MEMLOG_ML"})
    void commitsWhenACompactionCollectsItsPagesFirst(LocalCatalogMode mode) throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", PAGED);
      pagedTable(catalog, t);
      catalog.createTable(u, intSchema);
      Set<String> files = new HashSet<>();
      for (org.apache.iceberg.Snapshot snapshot : catalog.loadTable(t).snapshots()) {
        String list = snapshot.manifestListLocation();
        if (list != null && !list.startsWith("inline://")) {
          files.add(list);
        }
        for (ManifestFile manifest : snapshot.allManifests(io)) {
          files.add(manifest.path());
        }
      }
      assertThat(files).isNotEmpty();

      // A writer that has not read t's history drops it and appends to u in one transaction; another
      // compacts just after the record lands
      LogCatalog dropping = mode.catalog(io, "mem:///warehouse", "c", PAGED);
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", PAGED);
      CatalogTransaction txn = dropping.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().dropTable(t, true);
      txn.asCatalog().loadTable(u).newFastAppend().appendFile(file("u1")).commit();
      org.intentlog.memory.InMemorySharedLog log =
          LocalCatalogMode.sharedLog(io, "mem:///warehouse/catalog-c");
      boolean[] compacted = {false};
      log.intercept(new org.intentlog.memory.InMemorySharedLog.Interceptor() {
        @Override
        public org.intentlog.memory.InMemorySharedLog.ReadShape beforeRead(
            org.intentlog.memory.InMemorySharedLog.Request request) {
          if (request == org.intentlog.memory.InMemorySharedLog.Request.READ_THROUGH
              && !compacted[0]) {
            compacted[0] = true;
            other.log().compact();
          }
          return org.intentlog.memory.InMemorySharedLog.ReadShape.NORMAL;
        }
      });
      try {
        txn.commitTransaction();
      } finally {
        log.intercept(null);
      }
      assertThat(compacted[0]).as("a compaction landed just after the record").isTrue();
      LogCatalog reader = mode.catalog(io, "mem:///warehouse", "c", PAGED);
      assertThat(reader.tableExists(t)).isFalse();
      assertThat(reader.loadTable(u).currentSnapshot()).isNotNull();
      assertThat(files).noneMatch(file -> io.newInputFile(file).exists());
    }

    @ParameterizedTest
    @EnumSource(names = {"CAS", "MEMLOG"})
    void commitsWhenAManifestListIsUnreadable(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.createTable(t, intSchema);
      table.newFastAppend().appendFile(file("t1")).commit();
      table.newFastAppend().appendFile(file("t2")).commit();
      catalog.createTable(u, intSchema);
      io.deleteFile(catalog.loadTable(t).currentSnapshot().manifestListLocation());

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().dropTable(t, true);
      txn.asCatalog().loadTable(u).newFastAppend().appendFile(file("u1")).commit();
      txn.commitTransaction();
      assertThat(catalog.tableExists(t)).isFalse();
      assertThat(catalog.loadTable(u).currentSnapshot()).isNotNull();
    }
  }

  /**
   * Bug 97 (list-file writers stamp no partition): partition-vector judges a validated commit by
   * stamps of the partitions each landed commit changed, taken from the manifests its delta sends.
   * A writer that does not inline manifest lists (inline TM only, on a table others write with
   * inline lists) sends a snapshot whose list is a file, and no manifests: its commit stamped no
   * partition. A serializable overwrite of a partition, staged before that writer appended to the
   * partition, then merged past the append (an inline-ML writer's commit after it gave the branch
   * an inline head list again), where Iceberg's retry fails it: the overwrite left the append's
   * file live. A snapshot with a list file now stamps every partition. Found by the 2026-11-17
   * design review (two reviewers independently); the retry oracle runs one writer mode at a time.
   */
  @Nested
  class AValidatedOverwritePastAListFileWritersAppend {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.IntegerType.get()),
        Types.NestedField.required(2, "cat", Types.StringType.get()));
    private final org.apache.iceberg.PartitionSpec spec =
        org.apache.iceberg.PartitionSpec.builderFor(schema).identity("cat").build();

    private org.apache.iceberg.DataFile file(String name, String cat) {
      return org.apache.iceberg.DataFiles.builder(spec)
          .withPath("mem:///data/" + name + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .withPartitionPath("cat=" + cat)
          .build();
    }

    @ParameterizedTest
    @ValueSource(strings = {"partition-vector", "blind-append", "manifest-window", "concern-vector"})
    void failsAsIcebergsRetryDoes(String encoding) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> props = Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      LogCatalog writer = LocalCatalogMode.MEMLOG_ML.catalog(io, "mem:///warehouse", "c", props);
      writer.createNamespace(Namespace.of("ns"));
      Table table = writer.buildTable(t, schema).withPartitionSpec(spec)
          .withProperty("format-version", "2").create();
      table.newFastAppend().appendFile(file("p0", "p")).appendFile(file("q0", "q")).commit();
      long read = table.currentSnapshot().snapshotId();
      LogCatalog listFiles =
          LocalCatalogMode.MEMLOG_TM.catalog(io, "mem:///warehouse", "c", props);
      LogCatalog inlineLists =
          LocalCatalogMode.MEMLOG_ML.catalog(io, "mem:///warehouse", "c", props);
      org.intentlog.memory.InMemorySharedLog log =
          LocalCatalogMode.sharedLog(io, "mem:///warehouse/catalog-c");
      boolean[] raced = {false};
      log.intercept(new org.intentlog.memory.InMemorySharedLog.Interceptor() {
        @Override
        public org.intentlog.memory.InMemorySharedLog.WriteFault beforeWrite(
            org.intentlog.memory.InMemorySharedLog.Request request, byte[] payload) {
          if (request == org.intentlog.memory.InMemorySharedLog.Request.APPEND && !raced[0]) {
            raced[0] = true;
            listFiles.loadTable(t).newFastAppend().appendFile(file("w-p", "p")).commit();
            inlineLists.loadTable(t).newFastAppend().appendFile(file("w-q", "q")).commit();
          }
          return org.intentlog.memory.InMemorySharedLog.WriteFault.NONE;
        }
      });
      org.apache.iceberg.expressions.Expression inP =
          org.apache.iceberg.expressions.Expressions.equal("cat", "p");
      try {
        assertThatThrownBy(() -> table.newOverwrite()
                .overwriteByRowFilter(inP)
                .addFile(file("r-p", "p"))
                .validateFromSnapshot(read)
                .conflictDetectionFilter(inP)
                .validateNoConflictingData()
                .validateNoConflictingDeletes()
                .commit())
            .isInstanceOf(ValidationException.class)
            .hasMessageContaining("w-p");
      } finally {
        log.intercept(null);
      }
      assertThat(raced[0]).isTrue();
    }
  }

  /**
   * Bug 101 (missing table: namespace exception): CatalogMutation's {@code updateTable}, the
   * pointer update a commit stages, threw NoSuchNamespaceException for a table its read does not
   * hold, where its inline updates, drops and renames throw NoSuchTableException. A commit through
   * Iceberg stages an update only on a read that holds its table, so the mismatch reached callers
   * of CatalogMutation itself. It now throws NoSuchTableException. Found by the 2026-11-17 design
   * review (API reviewer).
   */
  @Nested
  class AnUpdateOfATableTheReadDoesNotHold {

    @Test
    void throwsNoSuchTable() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND);
      catalog.createNamespace(mixedNs);
      CatalogMutation mutation = new CatalogMutation(catalog.log().read());

      assertThatThrownBy(() -> mutation.updateTable(mixed, WAREHOUSE + "/ns/t/v1.metadata.json"))
          .isInstanceOf(NoSuchTableException.class)
          .hasMessage("Table does not exist: ns.t");
      assertThatThrownBy(() -> mutation.updateTableInline(mixed, new byte[0], (byte) 0))
          .isInstanceOf(NoSuchTableException.class)
          .hasMessage("Table does not exist: ns.t");
    }
  }

  /** A store that counts its closes, which a catalog can load by name ({@code io-impl}). */
  public static class CountingClosesFileIO extends InMemoryAtomicFileIO {
    final java.util.concurrent.atomic.AtomicInteger closes =
        new java.util.concurrent.atomic.AtomicInteger();

    public CountingClosesFileIO() {}

    @Override
    public void close() {
      closes.incrementAndGet();
    }
  }

  /**
   * Bug 102 (catalog never closed its FileIO): FileIOCatalog loads its FileIO from its properties
   * ({@code io-impl}) when it is not given one, but LogCatalog did not override {@code close()}:
   * closing the catalog closed only its metrics reporter, and the FileIO (an S3, GCS or ADLS
   * client, with its connections and threads) stayed open. JdbcCatalog, HadoopCatalog,
   * InMemoryCatalog and RESTCatalog close the FileIO they create. The catalog now closes what it
   * opened itself, and leaves a FileIO or log it was given to its caller, who may share it with
   * other catalogs. Found by the 2026-11-17 design review (API reviewer).
   */
  @Nested
  class ClosingTheCatalog {

    @Test
    void closesTheFileIOItLoaded() throws IOException {
      FileIOCatalog catalog = new FileIOCatalog();
      catalog.initialize("c", Map.of(
          CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE,
          CatalogProperties.FILE_IO_IMPL, CountingClosesFileIO.class.getName()));
      catalog.createNamespace(mixedNs);
      CountingClosesFileIO io = (CountingClosesFileIO) catalog.io();
      assertThat(io.closes).hasValue(0);

      catalog.close();

      assertThat(io.closes).hasValue(1);
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "MEMLOG", "AZLOG"})
    void leavesWhatItWasGivenToItsCaller(LocalCatalogMode mode) throws IOException {
      CountingClosesFileIO io = new CountingClosesFileIO();
      LogCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);

      catalog.close();

      assertThat(io.closes).hasValue(0);
      assertThat(catalog(io, mode).namespaceExists(mixedNs)).isTrue();
    }
  }

  /**
   * Bug 103 (immutable properties map refused): LogCatalog kept the map of properties its
   * constructor was given, and {@code initialize} added its own properties to it, so a catalog
   * given an immutable map ({@code Map.of}, Guava's ImmutableMap) failed to initialize with an
   * UnsupportedOperationException, and one given a mutable map changed its caller's map. The
   * catalog now keeps a copy. Found by the 2026-11-17 design review (API reviewer).
   */
  @Nested
  class ACatalogGivenItsPropertiesAsAMap {

    @Test
    void initializesFromAnImmutableMap() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog =
          new FileIOCatalog("c", CATALOG, io, Map.of(LogCatalogProperties.RACE_MIN_WAIT_MS, "0"));

      catalog.initialize("c", Map.of(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE));
      catalog.createNamespace(mixedNs);

      assertThat(catalog.namespaceExists(mixedNs)).isTrue();
      assertThat(catalog.properties())
          .containsEntry(LogCatalogProperties.RACE_MIN_WAIT_MS, "0")
          .containsEntry(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE);
    }

    @Test
    void leavesTheCallersMapAsItWas() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> given = new HashMap<>(Map.of(LogCatalogProperties.RACE_MIN_WAIT_MS, "0"));
      LogCatalog catalog = new LogCatalog("c", LocalCatalogMode.sharedLog(io, CATALOG), io, given);

      catalog.initialize("c", Map.of(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE));

      assertThat(given).containsExactly(Map.entry(LogCatalogProperties.RACE_MIN_WAIT_MS, "0"));
      assertThat(catalog.properties()).containsKey(CatalogProperties.WAREHOUSE_LOCATION);
    }
  }

  /** The objects under {@code location}'s metadata directory. */
  private static Set<String> metadataDirectory(InMemoryAtomicFileIO io, String location) {
    Set<String> files = new HashSet<>();
    io.listPrefix(location + "/metadata/").forEach(info -> files.add(info.location()));
    return files;
  }

  /**
   * Bug 104 (oversized record retried as conflict): on a log that cannot replace itself (the
   * segmented log on Append Blobs; a shared log with a record limit), the commit loop rejects a
   * record larger than one append stores before sending it (TOO_LARGE, Bug 71 (append past
   * store's size cap)). CatalogLog mapped that rejection, as every one but a conflict, to
   * CommitFailedException, which Iceberg retries: a table update or a snapshot producer sent the
   * same record four more times, with backoff, and the catalog's own drops, renames and namespace
   * changes retried it as often. It now throws RecordTooLargeException, a CleanableFailure that is
   * not a CommitFailedException: Iceberg does not retry it, and cleans up what the commit wrote.
   * Found by the 2026-11-17 design review (API reviewer). The records here are larger than the
   * log stores even with their inline updates in metadata files (ARecordOverTheLogsBound...).
   */
  @Nested
  class ARecordLargerThanTheLogStores {

    @Test
    void failsAtOnce() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.MEMLOG_TM);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      Set<String> before = metadataDirectory(io, table.location());
      LocalCatalogMode.sharedLog(io, CATALOG).limitRecordBytes(64);
      long sent = catalog.log().counts().rejected();

      assertThatThrownBy(() -> table.updateProperties().set("k", bigValue(8192)).commit())
          .isInstanceOf(RecordTooLargeException.class)
          .isInstanceOf(org.apache.iceberg.exceptions.CleanableFailure.class)
          .isNotInstanceOf(CommitFailedException.class);

      assertThat(catalog.log().counts().rejected() - sent).as("commits rejected").isEqualTo(1);
      assertThat(catalog.log().counts().evicted()).as("the update evicted first").isEqualTo(1);
      assertThat(metadataDirectory(io, table.location()))
          .as("the metadata file its eviction wrote, deleted")
          .isEqualTo(before);
      assertThat(catalog.loadTable(mixed).properties()).doesNotContainKey("k");
    }

    @Test
    void aSnapshotProducerCleansUp() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.MEMLOG_ML);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      Set<String> before = metadataDirectory(io, table.location());
      LocalCatalogMode.sharedLog(io, CATALOG).limitRecordBytes(64);
      long sent = catalog.log().counts().rejected();

      assertThatThrownBy(() -> table.newFastAppend().appendFile(dataFile("a")).commit())
          .isInstanceOf(RecordTooLargeException.class);

      assertThat(catalog.log().counts().rejected() - sent).as("commits rejected").isEqualTo(1);
      assertThat(metadataDirectory(io, table.location())).as("its manifest deleted")
          .isEqualTo(before);
      assertThat(catalog.loadTable(mixed).currentSnapshot()).isNull();
    }

    @Test
    void aTransactionDeletesTheFilesOfTheTablesItDrops() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.MEMLOG_ML);
      TableIdentifier u = TableIdentifier.of(mixedNs, "u");
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      catalog.createTable(u, intSchema);
      Set<String> before = metadataDirectory(io, table.location());
      Set<String> beforeU = metadataDirectory(io, catalog.loadTable(u).location());
      // the drop writes the manifests whose content the catalog held to their files too, which
      // stay (heldManifests)
      Set<String> held = heldManifests(catalog, mixed);
      LocalCatalogMode.sharedLog(io, CATALOG).limitRecordBytes(64);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().dropTable(mixed, false);
      txn.asCatalog().loadTable(u).updateProperties().set("k", bigValue(8192)).commit();
      assertThatThrownBy(txn::commitTransaction).isInstanceOf(RecordTooLargeException.class);

      assertThat(catalog.tableExists(mixed)).isTrue();
      Set<String> left = new HashSet<>(metadataDirectory(io, table.location()));
      left.removeAll(held);
      assertThat(left).as("what the drop wrote, deleted").isEqualTo(before);
      assertThat(metadataDirectory(io, catalog.loadTable(u).location()))
          .as("what the eviction of u's update wrote, deleted")
          .isEqualTo(beforeU);
    }
  }

  /**
   * Bug 118 (refused writes reported unknown): a conditional write that the store refused with a
   * client error (a 403, a 400) surfaced as the SDK's own exception, which AtomicFileLog let out
   * and the commit loop took for a write of unknown outcome: it waited, read the catalog, sent the
   * record again, and after ten sends reported the commit unknown (CommitStateUnknownException),
   * which Iceberg neither retries nor cleans up after. A refused write is refused every time. The
   * fork's FileIOs now raise StorageRefusedException for a client error that proves nothing landed
   * (on the write's only attempt), AtomicFileLog maps it to LogRefusedException, the commit loop
   * rejects the commit at once (REFUSED), and CatalogLog throws CommitRefusedException: a
   * CleanableFailure that Iceberg does not retry, so a snapshot producer deletes what it wrote. An
   * error no FileIO classifies still leaves the outcome unknown. Found by a review of the commit
   * loop's failures.
   */
  @Nested
  class AWriteTheStoreRefuses {

    /** Refuses every conditional write of the catalog object, as {@code fault} says. */
    private void fail(InMemoryAtomicFileIO io, InMemoryAtomicFileIO.Fault fault) {
      io.injectFaults((location, strategy) ->
          location.equals(CATALOG) ? fault : InMemoryAtomicFileIO.Fault.NONE);
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "CAS_TM", "APPEND_ML"})
    void aSnapshotProducerFailsAtOnceAndCleansUp(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, mode);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      Set<String> before = metadataDirectory(io, table.location());
      byte[] object = io.bytes(CATALOG);
      long rejected = catalog.log().counts().rejected();
      fail(io, InMemoryAtomicFileIO.Fault.REFUSED);

      assertThatThrownBy(() -> table.newFastAppend().appendFile(dataFile("a")).commit())
          .isInstanceOf(CommitRefusedException.class)
          .isInstanceOf(org.apache.iceberg.exceptions.CleanableFailure.class)
          .isNotInstanceOf(CommitFailedException.class)
          .hasStackTraceContaining("StorageRefusedException");

      assertThat(io.injected(InMemoryAtomicFileIO.Fault.REFUSED)).as("sent once").isEqualTo(1);
      assertThat(io.bytes(CATALOG)).as("nothing landed").isEqualTo(object);
      assertThat(catalog.log().counts().rejected() - rejected).as("rejected").isEqualTo(1);
      assertThat(catalog.log().counts().unknown()).as("unknown").isZero();
      assertThat(metadataDirectory(io, table.location()))
          .as("what the producer wrote, deleted")
          .isEqualTo(before);
      fail(io, InMemoryAtomicFileIO.Fault.NONE);
      assertThat(catalog.loadTable(mixed).currentSnapshot()).isNull();
    }

    /** The catalog's own operations retry a conflict, not a refusal. */
    @Test
    void aNamespaceChangeFailsAtOnce() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND);
      catalog.createNamespace(mixedNs);
      fail(io, InMemoryAtomicFileIO.Fault.REFUSED);

      assertThatThrownBy(() -> catalog.createNamespace(Namespace.of("other")))
          .isInstanceOf(CommitRefusedException.class);
      assertThatThrownBy(() -> catalog.setProperties(mixedNs, Map.of("k", "v")))
          .isInstanceOf(CommitRefusedException.class);

      assertThat(io.injected(InMemoryAtomicFileIO.Fault.REFUSED)).as("sent once each")
          .isEqualTo(2);
      fail(io, InMemoryAtomicFileIO.Fault.NONE);
      assertThat(catalog.namespaceExists(Namespace.of("other"))).isFalse();
      assertThat(catalog.loadNamespaceMetadata(mixedNs)).doesNotContainKey("k");
    }

    @Test
    void creatingTheCatalogFailsAtOnce() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      fail(io, InMemoryAtomicFileIO.Fault.REFUSED);

      assertThatThrownBy(() -> catalog(io, LocalCatalogMode.APPEND))
          .isInstanceOf(CommitRefusedException.class);

      assertThat(io.injected(InMemoryAtomicFileIO.Fault.REFUSED)).as("sent once").isEqualTo(1);
      assertThat(io.newInputFile(CATALOG).exists()).isFalse();
    }

    /**
     * A write that fails with an error the FileIO does not classify may have landed: the commit
     * waits, reads to settle it, and sends again (Bug 113), and with every send failing ends
     * unknown.
     */
    @Test
    void anUnclassifiedErrorStillEndsUnknownAfterBackoff() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of(
          LogCatalogProperties.RACE_BASIS, "fixed", LogCatalogProperties.RACE_MIN_WAIT_MS, "1"));
      catalog.createNamespace(mixedNs);
      fail(io, InMemoryAtomicFileIO.Fault.FAIL_BEFORE);

      org.intentlog.CommitTrace.open();
      try {
        assertThatThrownBy(() -> catalog.setProperties(mixedNs, Map.of("k", "v")))
            .isInstanceOf(CommitStateUnknownException.class);
        assertThat(org.intentlog.CommitTrace.drain().stream()
                .filter(e -> e.kind() == org.intentlog.CommitTrace.Kind.BACKOFF))
            .as("a wait before each read that settles a send")
            .hasSize(org.intentlog.RuntimeConfig.DEFAULT_MAX_ATTEMPTS);
      } finally {
        org.intentlog.CommitTrace.close();
      }
      assertThat(io.injected(InMemoryAtomicFileIO.Fault.FAIL_BEFORE))
          .isEqualTo(org.intentlog.RuntimeConfig.DEFAULT_MAX_ATTEMPTS);
      assertThat(catalog.log().counts().unknown()).isEqualTo(1);
    }
  }

  /**
   * A record over the log's bound: {@code fileio.catalog.inline.max.update.size} bounds one
   * table's update, not a record, and a log that cannot replace itself (the segmented log on Append
   * Blobs: one block; a shared log with a record limit) rejects a larger record before sending it
   * (TOO_LARGE, Bug 104 (oversized record retried as conflict)), which no retry changes: a catalog
   * transaction over several inline tables, or one update under the limit but over the block with
   * its envelope, could never land. A record over the bound now sends its inline updates and
   * creates to metadata files, largest first, until it fits, as an update too large to inline goes
   * (CatalogLog.commit); one that does not fit with none left still fails, and the files its
   * evictions wrote are deleted. Found by the 2026-11-17 design review (API reviewer).
   */
  @Nested
  class ARecordOverTheLogsBoundEvictsInlineUpdates {

    /** The segments' blocks: each update below fits in one, and the transactions' records don't. */
    private static final int BLOCK = 8192;

    /**
     * A catalog in {@code mode} (an AZLOG one) whose log's segments take blocks of {@code bytes}.
     * Unpaged whatever the suite's paging: at a window of 0, the commit a test races a transaction
     * with seals the snapshot the transaction's append is on, and replay refuses the record as
     * {@code sealed: ...} before any eviction is judged.
     */
    private LogCatalog onBlocks(InMemoryAtomicFileIO io, LocalCatalogMode mode, long bytes) {
      LocalCatalogMode.azureStore(io, CATALOG).limitBlockBytes(bytes);
      return mode.catalog(io, WAREHOUSE, "c", Map.of(LogCatalogProperties.SNAPSHOT_BLOCK, "0"));
    }

    private TableIdentifier table(String name) {
      return TableIdentifier.of(mixedNs, name);
    }

    private boolean inline(Table table) {
      return ((org.apache.iceberg.HasTableOperations) table).operations().current()
          .metadataFileLocation().startsWith("inline://");
    }

    /** The largest block the catalog's segments took. */
    private int largestBlock(InMemoryAtomicFileIO io) {
      return LocalCatalogMode.azureStore(io, CATALOG).appends().stream()
          .mapToInt(a -> a.block().length).max().orElse(0);
    }

    @Test
    void theBoundIsTheLogs() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog azure = onBlocks(io, LocalCatalogMode.AZLOG_TM, BLOCK);
      assertThat(azure.log().maxRecordBytes())
          .as("a block less a frame's overhead, at K = %s", LocalCatalogMode.AZURE_BLOCKS)
          .isEqualTo(BLOCK - org.intentlog.segments.SegmentFrames.MAX_OVERHEAD);

      // a log that replaces itself writes a larger record in a replace: it has no bound
      InMemoryAtomicFileIO capped = new InMemoryAtomicFileIO();
      capped.limitAppendBytes(4096);
      assertThat(catalog(capped, LocalCatalogMode.APPEND_TM).log().maxRecordBytes()).isZero();
      assertThat(catalog(new InMemoryAtomicFileIO(), LocalCatalogMode.MEMLOG_TM).log()
          .maxRecordBytes()).isZero();
    }

    @ParameterizedTest
    @EnumSource(names = {"AZLOG_TM", "AZLOG_ML"})
    void aTransactionOverTheBoundEvictsItsLargestTables(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, mode, BLOCK);
      Map<TableIdentifier, Integer> sizes =
          Map.of(table("a"), 2500, table("b"), 3000, table("c"), 3500);
      catalog.createNamespace(mixedNs);
      sizes.keySet().forEach(id -> catalog.createTable(id, intSchema));

      // each table's update fits in a block, and the three do not
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      sizes.forEach((id, size) -> {
        Table table = txn.asCatalog().loadTable(id);
        table.updateProperties().set("k", bigValue(size)).commit();
        table.newFastAppend().appendFile(dataFile(id.name())).commit();
      });
      txn.commitTransaction();

      LogCatalog reader = catalog(io, mode);
      sizes.forEach((id, size) -> {
        Table table = reader.loadTable(id);
        assertThat(table.properties()).as("%s", id).containsEntry("k", bigValue(size));
        assertThat(dataFiles(table)).containsExactly("mem:///data/" + id.name() + ".parquet");
        manifestLists(io, table);
      });
      assertThat(inline(reader.loadTable(table("c")))).as("the largest, evicted").isFalse();
      assertThat(inline(reader.loadTable(table("a")))).as("a, inline").isTrue();
      assertThat(inline(reader.loadTable(table("b")))).as("b, inline").isTrue();
      assertThat(catalog.log().counts().evicted()).isEqualTo(1);
      assertThat(largestBlock(io)).as("the transaction's block").isLessThanOrEqualTo(BLOCK);
    }

    @ParameterizedTest
    @EnumSource(names = {"AZLOG_TM", "AZLOG_ML"})
    void anUpdateUnderTheInlineLimitButOverTheBoundGoesToAMetadataFile(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, mode, BLOCK);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("a")).commit();
      assertThat(inline(catalog.loadTable(mixed))).isTrue();

      // under fileio.catalog.inline.max.update.size (4 MiB), over the block
      table.updateProperties().set("k", bigValue(2 * BLOCK)).commit();

      Table read = catalog(io, mode).loadTable(mixed);
      assertThat(read.properties()).containsEntry("k", bigValue(2 * BLOCK));
      assertThat(dataFiles(read)).containsExactly("mem:///data/a.parquet");
      assertThat(inline(read)).as("evicted").isFalse();
      manifestLists(io, read);

      // and its next update that fits goes inline again
      read.updateProperties().remove("k").commit();
      assertThat(inline(catalog(io, mode).loadTable(mixed))).as("back inline").isTrue();
    }

    @ParameterizedTest
    @EnumSource(names = {"AZLOG_TM", "AZLOG_ML"})
    void aCreateOverTheBoundGoesToAMetadataFile(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, mode, BLOCK);
      catalog.createNamespace(mixedNs);

      org.apache.iceberg.Transaction create = catalog.buildTable(mixed, intSchema)
          .withProperty("k", bigValue(2 * BLOCK))
          .createTransaction();
      create.newFastAppend().appendFile(dataFile("a")).commit();
      create.commitTransaction();

      Table read = catalog(io, mode).loadTable(mixed);
      assertThat(read.properties()).containsEntry("k", bigValue(2 * BLOCK));
      assertThat(dataFiles(read)).containsExactly("mem:///data/a.parquet");
      assertThat(inline(read)).as("created as a pointer table").isFalse();
      manifestLists(io, read);
    }

    /**
     * Bug 196 (evicted files kept on rename): a record that fit once evicted, refused because a
     * view it renames was dropped since (NoSuchViewException), deletes what its eviction wrote, as
     * a record refused for any reason does. Before, the commit deleted them for the exceptions it
     * listed, which NoSuchViewException was not among, and the files stayed.
     */
    @ParameterizedTest
    @EnumSource(names = {"AZLOG_TM", "AZLOG_ML"})
    void aRecordRefusedForAViewDroppedSinceDeletesWhatItsEvictionWrote(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, mode, BLOCK);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      TableIdentifier view = TableIdentifier.of(mixedNs, "v");
      catalog.buildView(view).withSchema(intSchema).withDefaultNamespace(mixedNs)
          .withQuery("spark", "select 1").create();
      Set<String> before = new HashSet<>(metadataDirectory(io, table.location()));

      // an update over the block, which fits once evicted, and the view's rename
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(mixed).updateProperties().set("k", bigValue(2 * BLOCK)).commit();
      txn.asViewCatalog().renameView(view, TableIdentifier.of(mixedNs, "w"));
      catalog(io, mode).dropView(view);

      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(org.apache.iceberg.exceptions.NoSuchViewException.class);

      assertThat(catalog.log().counts().evicted()).as("the table's update evicted").isEqualTo(1);
      assertThat(metadataDirectory(io, table.location()))
          .as("the file its eviction wrote, deleted")
          .isEqualTo(before);
      assertThat(catalog(io, mode).loadTable(mixed).properties()).doesNotContainKey("k");
    }

    @ParameterizedTest
    @EnumSource(names = {"AZLOG_TM", "AZLOG_ML"})
    void aRecordThatDoesNotFitEvictedFailsAndDeletesWhatItsEvictionsWrote(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, mode, BLOCK);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);

      // a namespace property over the block, which no eviction shrinks
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      Table staged = txn.asCatalog().loadTable(mixed);
      staged.updateProperties().set("k", bigValue(BLOCK / 2)).commit();
      staged.newFastAppend().appendFile(dataFile("a")).commit();
      ((org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog())
          .setProperties(mixedNs, Map.of("k", bigValue(2 * BLOCK)));
      Set<String> before = new HashSet<>(metadataDirectory(io, table.location()));
      // the append's manifest, which its producer wrote: a file, or held until the commit, when
      // the eviction writes it to its file, the producer's still
      if (catalog.inlineManifestBuffers() != null) {
        before.addAll(catalog.inlineManifestBuffers().paths());
      }

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(RecordTooLargeException.class);

      assertThat(catalog.log().counts().evicted()).as("the table's update evicted").isEqualTo(1);
      assertThat(metadataDirectory(io, table.location()))
          .as("the files its eviction wrote, deleted")
          .isSubsetOf(before);
      Table read = catalog(io, mode).loadTable(mixed);
      assertThat(read.properties()).doesNotContainKey("k");
      assertThat(read.currentSnapshot()).isNull();
      assertThat(inline(read)).isTrue();
    }

    @ParameterizedTest
    @EnumSource(names = {"AZLOG_TM", "AZLOG_ML"})
    void aCreateWhoseMetadataFileItselfIsOverTheBoundFails(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, mode, BLOCK);
      catalog.createNamespace(mixedNs);
      // a name that compresses little: an inline create compresses its metadata
      java.util.Random random = new java.util.Random(1);
      StringBuilder name = new StringBuilder();
      for (int i = 0; i < 4 * BLOCK; i++) {
        name.append((char) ('a' + random.nextInt(26)));
      }
      String location = WAREHOUSE + "/" + name;

      assertThatThrownBy(
              () -> catalog.buildTable(mixed, intSchema).withLocation(location).create())
          .isInstanceOf(RecordTooLargeException.class);

      assertThat(catalog.log().counts().evicted()).isEqualTo(1);
      assertThat(metadataDirectory(io, location)).as("its metadata file, deleted").isEmpty();
      assertThat(catalog.tableExists(mixed)).isFalse();
    }

    /**
     * A catalog transaction's delta built on a version of its table that changed since goes to a
     * metadata file last: a metadata file applies only on the version it was built on, so its
     * eviction would fail the transaction (or, applied to the version read since, lose the change).
     * Changed since, that is, by the read the commit stages on: the newest the catalog holds
     * (docs/CATALOG_TRANSACTIONS.md "One read"), which here has read the other writer's append.
     */
    @Test
    void aDeltaBuiltOnAnOlderVersionIsEvictedLast() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, LocalCatalogMode.AZLOG_ML, BLOCK);
      LogCatalog other = catalog(io, LocalCatalogMode.AZLOG_ML);
      TableIdentifier u = table("u");
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("x")).commit();
      catalog.createTable(u, intSchema);
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(mixed).newFastAppend().appendFile(dataFile("a"))
          .set("big", bigValue(5000)).commit();
      txn.asCatalog().loadTable(u).updateProperties().set("k", bigValue(3500)).commit();
      other.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();
      catalog.loadTable(mixed);

      // mixed's delta is the larger, and the transaction read the version before b
      txn.commitTransaction();

      LogCatalog reader = catalog(io, LocalCatalogMode.AZLOG_ML);
      assertThat(dataFiles(reader.loadTable(mixed))).containsExactly(
          "mem:///data/a.parquet", "mem:///data/b.parquet", "mem:///data/x.parquet");
      assertThat(inline(reader.loadTable(mixed))).as("mixed, merged inline").isTrue();
      assertThat(reader.loadTable(u).properties()).containsEntry("k", bigValue(3500));
      assertThat(inline(reader.loadTable(u))).as("u, evicted").isFalse();
    }

    /**
     * As above, where the catalog has not read the other writer's append: the commit, staged on the
     * transaction's read, finds mixed's delta built on its version there and evicts it, the larger,
     * to a metadata file, which applies only on the version it was built on, so the record conflicts
     * where it lands. A transaction run again reads the append, and lands.
     */
    @Test
    void aDeltaWhoseTableChangedUnreadMayBeEvictedAndConflict() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, LocalCatalogMode.AZLOG_ML, BLOCK);
      LogCatalog other = catalog(io, LocalCatalogMode.AZLOG_ML);
      TableIdentifier u = table("u");
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("x")).commit();
      catalog.createTable(u, intSchema);
      java.util.function.Consumer<CatalogTransaction> stage = txn -> {
        txn.asCatalog().loadTable(mixed).newFastAppend().appendFile(dataFile("a"))
            .set("big", bigValue(5000)).commit();
        txn.asCatalog().loadTable(u).updateProperties().set("k", bigValue(3500)).commit();
      };
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      stage.accept(txn);
      other.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();

      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("whole: a metadata location");
      CatalogTransaction again =
          catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      stage.accept(again);
      again.commitTransaction();

      LogCatalog reader = catalog(io, LocalCatalogMode.AZLOG_ML);
      assertThat(dataFiles(reader.loadTable(mixed))).containsExactly(
          "mem:///data/a.parquet", "mem:///data/b.parquet", "mem:///data/x.parquet");
      assertThat(reader.loadTable(u).properties()).containsEntry("k", bigValue(3500));
    }

    @Test
    void aDeltaBuiltOnAnOlderVersionThatMustBeEvictedConflicts() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = onBlocks(io, LocalCatalogMode.AZLOG_ML, BLOCK);
      LogCatalog other = catalog(io, LocalCatalogMode.AZLOG_ML);
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      table.newFastAppend().appendFile(dataFile("x")).commit();
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(mixed).newFastAppend().appendFile(dataFile("a"))
          .set("big", bigValue(2 * BLOCK)).commit();
      other.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();
      Set<String> before = new HashSet<>(metadataDirectory(io, table.location()));
      // the append's manifest, which its producer wrote: a file, or held until the commit, which
      // writes it to its file before it finds the update must go to a metadata file (MD3)
      if (catalog.inlineManifestBuffers() != null) {
        before.addAll(catalog.inlineManifestBuffers().paths());
      }
      // and the manifests the table's snapshots name, whose content the catalog may hold: the
      // update, going to a metadata file, first writes those of the version it read (x's) to
      // their own paths, and an attempt that fails leaves them, which a racing writer's landed
      // record may need (MD7)
      Table latest = catalog(io, LocalCatalogMode.AZLOG_ML).loadTable(mixed);
      for (org.apache.iceberg.Snapshot snapshot : latest.snapshots()) {
        for (ManifestFile manifest : snapshot.allManifests(latest.io())) {
          before.add(manifest.path());
        }
      }

      // staged on the transaction's read, the update goes to a metadata file, which applies only
      // on the version it was built on: its record conflicts where it lands
      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("whole: a metadata location");

      Table read = catalog(io, LocalCatalogMode.AZLOG_ML).loadTable(mixed);
      assertThat(dataFiles(read)).as("b kept")
          .containsExactly("mem:///data/b.parquet", "mem:///data/x.parquet");
      assertThat(metadataDirectory(io, table.location())).isSubsetOf(before);
    }

    // A record over the bound that holds manifests' content writes the largest of them to its file
    // first, across its tables, and evicts a table only once it holds none (INLINE_MANIFESTS.md
    // MD3), as an update past fileio.catalog.inline.max.update.size does: a manifest written is one
    // PUT, and its table stays inline, where an eviction writes every manifest the table holds

    /** A catalog that inlines manifests' content, on segments of blocks of {@code bytes}. */
    private LogCatalog withContent(InMemoryAtomicFileIO io, long bytes) {
      LocalCatalogMode.azureStore(io, CATALOG).limitBlockBytes(bytes);
      return LocalCatalogMode.AZLOG_ML.catalog(io, WAREHOUSE, "c", Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "0", LogCatalog.INLINE_MANIFEST_CONTENT, "true"));
    }

    /**
     * Appends {@code count} files to {@code table}, their paths random letters, which compress
     * little: the append's manifest holds about 22 bytes of content a file.
     */
    private void appendMany(Table table, String name, int count) {
      java.util.Random random = new java.util.Random(name.hashCode());
      org.apache.iceberg.AppendFiles append = table.newFastAppend();
      for (int i = 0; i < count; i++) {
        StringBuilder path = new StringBuilder(name).append('-');
        for (int j = 0; j < 32; j++) {
          path.append((char) ('a' + random.nextInt(26)));
        }
        append.appendFile(dataFile(path.toString()));
      }
      append.commit();
    }

    /** The manifests {@code reader}'s catalog pools for {@code id}. */
    private List<org.apache.iceberg.ManifestFile> pooled(LogCatalog reader, TableIdentifier id) {
      CatalogState state = reader.log().read().state();
      return new java.util.ArrayList<>(state.manifestPool(state.tableId(id)).values());
    }

    /** The manifests {@code catalog} wrote to their files for its records to fit. */
    private long shed(LogCatalog catalog) {
      return catalog.inlineManifestCounts().get(InlineManifests.Counts.SHED_RECORD);
    }

    /** Whether {@code manifest}'s content is pooled, and whether its file exists, as a pair. */
    private String held(InMemoryAtomicFileIO io, org.apache.iceberg.ManifestFile manifest) {
      return (InlineManifests.contentOf(manifest) != null ? "content" : "no content")
          + (io.bytes(manifest.path()) != null ? ", file" : ", no file");
    }

    @Test
    void aTransactionOverTheBoundWritesItsLargestManifestRatherThanEvictingATable() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = withContent(io, BLOCK);
      catalog.createNamespace(mixedNs);
      catalog.createTable(table("a"), intSchema);
      catalog.createTable(table("b"), intSchema);

      // each append's record fits in a block; the transaction's, holding both manifests, does not
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      appendMany(txn.asCatalog().loadTable(table("a")), "a", 250);
      appendMany(txn.asCatalog().loadTable(table("b")), "b", 200);
      txn.commitTransaction();

      assertThat(catalog.log().counts().evicted()).as("no table evicted").isZero();
      assertThat(shed(catalog)).as("one manifest written").isEqualTo(1);
      LogCatalog reader = catalog(io, LocalCatalogMode.AZLOG_ML);
      assertThat(inline(reader.loadTable(table("a")))).as("a, inline").isTrue();
      assertThat(inline(reader.loadTable(table("b")))).as("b, inline").isTrue();
      assertThat(dataFiles(reader.loadTable(table("a")))).hasSize(250);
      assertThat(dataFiles(reader.loadTable(table("b")))).hasSize(200);
      assertThat(pooled(reader, table("a"))).as("a's, the larger, written to its file")
          .singleElement().satisfies(m -> assertThat(held(io, m)).isEqualTo("no content, file"));
      assertThat(pooled(reader, table("b"))).as("b's, still inline")
          .singleElement().satisfies(m -> assertThat(held(io, m)).isEqualTo("content, no file"));
      assertThat(largestBlock(io)).as("the transaction's block").isLessThanOrEqualTo(BLOCK);
    }

    @Test
    void aCreateOverTheBoundWritesItsManifestAndIsCreatedInline() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = withContent(io, BLOCK);
      catalog.createNamespace(mixedNs);

      org.apache.iceberg.Transaction create =
          catalog.buildTable(mixed, intSchema).createTransaction();
      appendMany(create.table(), "a", 600);
      create.commitTransaction();

      assertThat(catalog.log().counts().evicted()).as("not evicted").isZero();
      assertThat(shed(catalog)).isEqualTo(1);
      LogCatalog reader = catalog(io, LocalCatalogMode.AZLOG_ML);
      assertThat(inline(reader.loadTable(mixed))).as("created inline").isTrue();
      assertThat(dataFiles(reader.loadTable(mixed))).hasSize(600);
      assertThat(pooled(reader, mixed)).singleElement()
          .satisfies(m -> assertThat(held(io, m)).isEqualTo("no content, file"));
    }

    @Test
    void aPointerTablesUpdateOverTheBoundWritesItsManifestAndComesBackInline() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = withContent(io, BLOCK);
      catalog.createNamespace(mixedNs);
      Table table = catalog.buildTable(mixed, intSchema)
          .withProperty("k", bigValue(2 * BLOCK))
          .create();
      assertThat(inline(catalog.loadTable(mixed))).as("created as a pointer table").isFalse();

      // the full update that brings it back inline, with its new snapshot's manifest
      org.apache.iceberg.Transaction update = table.newTransaction();
      update.updateProperties().remove("k").commit();
      appendMany(update.table(), "a", 600);
      update.commitTransaction();

      assertThat(catalog.log().counts().evicted()).as("only the create").isEqualTo(1);
      assertThat(shed(catalog)).isEqualTo(1);
      LogCatalog reader = catalog(io, LocalCatalogMode.AZLOG_ML);
      assertThat(inline(reader.loadTable(mixed))).as("back inline").isTrue();
      assertThat(dataFiles(reader.loadTable(mixed))).hasSize(600);
      assertThat(pooled(reader, mixed)).singleElement()
          .satisfies(m -> assertThat(held(io, m)).isEqualTo("no content, file"));
    }

    /**
     * A delta built on a version of its table older than the transaction's read: written without
     * a manifest's content, it still applies where it lands, where a metadata file would apply only
     * on the version it was built on and fail the transaction.
     */
    @Test
    void aDeltaBuiltOnAnOlderVersionWritesItsManifestRatherThanConflicting() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = withContent(io, BLOCK);
      LogCatalog other = catalog(io, LocalCatalogMode.AZLOG_ML);
      catalog.createNamespace(mixedNs);
      catalog.createTable(mixed, intSchema).newFastAppend().appendFile(dataFile("x")).commit();
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      appendMany(txn.asCatalog().loadTable(mixed), "a", 600);
      other.loadTable(mixed).newFastAppend().appendFile(dataFile("b")).commit();

      txn.commitTransaction();

      assertThat(catalog.log().counts().evicted()).as("not evicted").isZero();
      assertThat(shed(catalog)).isEqualTo(1);
      LogCatalog reader = catalog(io, LocalCatalogMode.AZLOG_ML);
      Table read = reader.loadTable(mixed);
      assertThat(inline(read)).as("merged inline").isTrue();
      assertThat(dataFiles(read)).hasSize(602)
          .contains("mem:///data/b.parquet", "mem:///data/x.parquet");
    }
  }

  /**
   * Bug 105 (warehouse slash doubled in locations): a catalog took its tables' default locations
   * from its warehouse property as given, so a warehouse with a trailing slash ({@code
   * s3://bucket/wh/}) put each table under a path with an empty segment ({@code
   * s3://bucket/wh//ns/t}): a prefix apart from the one the table has under the same warehouse
   * written without the slash. The catalog object's location already dropped the slash, as
   * JdbcCatalog and GlueCatalog drop it from their warehouse. The warehouse location now drops it
   * too. Found by the 2026-11-17 design review (API reviewer).
   */
  @Nested
  class AWarehouseWithATrailingSlash {

    @Test
    void placesTablesAsTheWarehouseWithoutIt() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      FileIOCatalog catalog = new FileIOCatalog("c", null, io, new HashMap<>());
      catalog.initialize("c", Map.of(
          CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE + "/",
          LogCatalogProperties.RACE_MIN_WAIT_MS, "0"));
      catalog.createNamespace(mixedNs);

      assertThat(catalog.createTable(mixed, intSchema).location()).isEqualTo(WAREHOUSE + "/ns/t");
      assertThat(io.bytes(WAREHOUSE + "/catalog")).as("the catalog object").isNotNull();
    }
  }

  /**
   * A store that refuses new files in the metadata directories under {@code under} once {@code
   * allowed} of them have been opened, as a prefix that loses write permission does.
   */
  static final class RefusingMetadataWrites extends InMemoryAtomicFileIO {
    final java.util.concurrent.atomic.AtomicInteger allowed =
        new java.util.concurrent.atomic.AtomicInteger(Integer.MAX_VALUE);
    volatile String under = "";

    @Override
    public OutputFile newOutputFile(String path) {
      if (path.startsWith(under) && path.contains("/metadata/")
          && allowed.getAndDecrement() <= 0) {
        throw new java.io.UncheckedIOException(new IOException("Write refused: " + path));
      }
      return super.newOutputFile(path);
    }
  }

  /** A table of three fast appends, whose lists an inline-ML catalog holds. */
  private Table threeAppends(LogCatalog catalog, TableIdentifier id) {
    Table table = catalog.createTable(id, intSchema);
    for (String name : List.of("a", "b", "c")) {
      table.newFastAppend().appendFile(dataFile(id.name() + name)).commit();
    }
    return table;
  }

  /**
   * Bug 106 (failed drop left its lists): a drop that keeps an inline table's files first writes
   * the table to its metadata directory: a manifest list file for each snapshot whose list the
   * catalog holds, then a metadata file naming them. A write that failed partway (the table's
   * storage refusing writes) failed the drop and left the list files written before it, which
   * nothing names; in a catalog transaction, a failure to write one dropped table also left every
   * file written for the tables before it. A drop now deletes what it wrote (best effort, logged)
   * whenever it fails before its record lands. Found by the 2026-11-17 design review (API
   * reviewer).
   */
  @Nested
  class ADropKeepingFilesItCannotWrite {
    private final TableIdentifier u = TableIdentifier.of(mixedNs, "u");

    @ParameterizedTest
    @ValueSource(ints = {1, 3}) // a list refused after the first; the metadata file, after three
    void deletesWhatItWrote(int allowed) {
      RefusingMetadataWrites io = new RefusingMetadataWrites();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND_ML);
      catalog.createNamespace(mixedNs);
      String location = threeAppends(catalog, mixed).location();
      Set<String> before = metadataDirectory(io, location);
      Set<String> held = heldManifests(catalog, mixed);
      io.allowed.set(allowed);

      assertThatThrownBy(() -> catalog.dropTable(mixed, false))
          .hasStackTraceContaining("Write refused");

      assertThat(catalog.tableExists(mixed)).isTrue();
      assertThat(without(metadataDirectory(io, location), held)).isEqualTo(before);
    }

    @Test
    void aTransactionDeletesWhatItWroteForEveryTable() {
      RefusingMetadataWrites io = new RefusingMetadataWrites();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND_ML);
      catalog.createNamespace(mixedNs);
      String t = threeAppends(catalog, mixed).location();
      String uLocation = threeAppends(catalog, u).location();
      Set<String> before = new HashSet<>(metadataDirectory(io, t));
      before.addAll(metadataDirectory(io, uLocation));
      Set<String> held = new HashSet<>(heldManifests(catalog, mixed));
      held.addAll(heldManifests(catalog, u));
      // The first table's three lists and metadata file are written; the other's are refused
      io.allowed.set(4);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().dropTable(mixed, false);
      txn.asCatalog().dropTable(u, false);
      assertThatThrownBy(txn::commitTransaction).hasStackTraceContaining("Write refused");

      assertThat(catalog.tableExists(mixed)).isTrue();
      assertThat(catalog.tableExists(u)).isTrue();
      Set<String> after = new HashSet<>(metadataDirectory(io, t));
      after.addAll(metadataDirectory(io, uLocation));
      assertThat(without(after, held)).isEqualTo(before);
    }
  }

  /**
   * {@code fileio.catalog.drop.force}: a drop that keeps an inline table's files, which cannot
   * write the table to its metadata directory (Bug 106 (failed drop left its lists)), drops it
   * anyway, and logs a warning. The table's files stay, with no metadata file to register, for a GC
   * by listing, as a purge whose writer fails after its drop landed leaves them. Without the option
   * the drop fails, and the table stays.
   */
  @Nested
  class AForcedDropOfATableItCannotWrite {
    private final TableIdentifier u = TableIdentifier.of(mixedNs, "u");
    private final Map<String, String> force = Map.of(LogCatalogProperties.DROP_FORCE, "true");

    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "APPEND_ML", "MEMLOG_ML"})
    void dropsTheTable(LocalCatalogMode mode) {
      RefusingMetadataWrites io = new RefusingMetadataWrites();
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", force);
      catalog.createNamespace(mixedNs);
      String location = threeAppends(catalog, mixed).location();
      Set<String> before = metadataDirectory(io, location);
      Set<String> held = heldManifests(catalog, mixed);
      io.allowed.set(mode.inlineML ? 1 : 0); // a list file and no more, or no metadata file

      assertThat(catalog.dropTable(mixed, false)).isTrue();

      assertThat(catalog.tableExists(mixed)).isFalse();
      assertThat(without(metadataDirectory(io, location), held))
          .as("the table's files, as they were")
          .isEqualTo(before);
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND_ML", "MEMLOG_ML"})
    void aTransactionDropsItsTables(LocalCatalogMode mode) {
      RefusingMetadataWrites io = new RefusingMetadataWrites();
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", force);
      catalog.createNamespace(mixedNs);
      String t = threeAppends(catalog, mixed).location();
      threeAppends(catalog, u);
      io.under = t + "/";
      io.allowed.set(0);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().dropTable(mixed, false);
      txn.asCatalog().loadTable(u).newFastAppend().appendFile(dataFile("ud")).commit();
      txn.commitTransaction();

      assertThat(catalog.tableExists(mixed)).isFalse();
      assertThat(metadataDirectory(io, t)).noneMatch(f -> f.endsWith(".metadata.json"));
      assertThat(dataFiles(catalog.loadTable(u))).contains("mem:///data/ud.parquet");
    }

    @Test
    void withoutItTheDropFails() {
      RefusingMetadataWrites io = new RefusingMetadataWrites();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND_ML);
      catalog.createNamespace(mixedNs);
      threeAppends(catalog, mixed);
      io.allowed.set(0);

      assertThatThrownBy(() -> catalog.dropTable(mixed, false))
          .hasStackTraceContaining("Write refused");
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().dropTable(mixed, false);
      assertThatThrownBy(txn::commitTransaction).hasStackTraceContaining("Write refused");
      assertThat(catalog.tableExists(mixed)).isTrue();
    }
  }

  /**
   * Bug 107 (create conflict reported as exists): a table create's record names its namespace's
   * version, which every create, drop or rename of a sibling bumps, so concurrent creates in one
   * namespace land one per round; after five rounds a create gave up with the conflict, which
   * Iceberg's builder reports as "Table was created concurrently", for a table that does not
   * exist. A create, and each catalog operation, that keeps losing its race waits between
   * attempts as the commit loop does after a lost race, and once its attempts run out throws
   * ServiceUnavailableException, nothing committed; only a create that finds its table taken by
   * then reports it existing. The creates here bind their names by the namespace's version
   * ({@code fileio.catalog.create.condition} namespace), under which siblings conflict.
   */
  @Nested
  class CreatesThatKeepLosingToSiblings {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");

    /**
     * Eight writers create eight tables in one namespace from threads a latch releases ({@link
     * #eightCreates}); every round has one winner, so five rounds leave three creates whose
     * attempts ran out. None may be told its table exists when it does not.
     */
    @Test
    void eightWritersInOneNamespace() throws Exception {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<TableIdentifier, Throwable> outcomes = eightCreates(io, ns, i -> BY_NAMESPACE);
      LogCatalog reader = memlogReader(io);
      outcomes.forEach((table, outcome) -> {
        if (outcome instanceof Created) {
          assertThat(reader.tableExists(table)).as("%s, created", table).isTrue();
        } else {
          assertThat(outcome)
              .as("%s, which %s", table, reader.tableExists(table) ? "exists" : "does not exist")
              .isNotInstanceOf(AlreadyExistsException.class)
              .isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
          assertThat(reader.tableExists(table)).as("%s, not created", table).isFalse();
        }
      });
    }

    /** A create that each attempt finds a sibling landed before: its attempts run out. */
    @ParameterizedTest
    @EnumSource(names = {"MEMLOG", "MEMLOG_TM"})
    void aCreateThatKeepsLosingIsUnavailable(LocalCatalogMode mode) {
      LogCatalog catalog = memlog(mode, BY_NAMESPACE);
      catalog.createNamespace(ns);
      LogCatalog other = memlog(mode, BY_NAMESPACE);
      int[] siblings = {0};

      Throwable thrown = raced(catalog, () -> other.createTable(
          TableIdentifier.of(ns, "s" + siblings[0]++), SCHEMA), () -> catalog.createTable(t, SCHEMA));

      assertThat(thrown).isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class)
          .hasCauseInstanceOf(CommitFailedException.class);
      assertThat(siblings[0]).isEqualTo(LogCatalog.OPERATION_ATTEMPTS);
      assertThat(catalog.tableExists(t)).isFalse();
    }

    /**
     * A create whose attempts ran out, and whose table another writer created before its last
     * read: it exists, and Iceberg reports it so.
     */
    @Test
    void aCreateWhoseTableExistsOnceItsAttemptsRunOutReportsIt() {
      LogCatalog catalog = memlog(LocalCatalogMode.MEMLOG, BY_NAMESPACE);
      catalog.createNamespace(ns);
      LogCatalog other = memlog(LocalCatalogMode.MEMLOG, BY_NAMESPACE);
      InMemorySharedLog shared = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
      int[] appends = {0};
      boolean[] inHook = {false};
      shared.intercept(new InMemorySharedLog.Interceptor() {
        @Override
        public InMemorySharedLog.WriteFault beforeWrite(
            InMemorySharedLog.Request request, byte[] payload) {
          if (request == InMemorySharedLog.Request.APPEND && !inHook[0]) {
            appends[0] += 1;
            nested(inHook, () -> other.createTable(
                TableIdentifier.of(ns, "s" + appends[0]), SCHEMA));
          }
          return InMemorySharedLog.WriteFault.NONE;
        }

        @Override
        public InMemorySharedLog.ReadShape beforeRead(InMemorySharedLog.Request request) {
          if (appends[0] == LogCatalog.OPERATION_ATTEMPTS && !inHook[0]
              && request != InMemorySharedLog.Request.READ_THROUGH) {
            appends[0] += 1;
            nested(inHook, () -> other.createTable(t, SCHEMA));
          }
          return InMemorySharedLog.ReadShape.NORMAL;
        }
      });
      try {
        // the builder's report of the conflict the create threw
        assertThatThrownBy(() -> catalog.createTable(t, SCHEMA))
            .isInstanceOf(AlreadyExistsException.class)
            .hasMessageContaining("created concurrently");
      } finally {
        shared.intercept(null);
      }
      assertThat(appends[0]).isEqualTo(LogCatalog.OPERATION_ATTEMPTS + 1);
      assertThat(catalog.tableExists(t)).isTrue();
    }

    /** A namespace create that each attempt finds a sibling namespace landed before. */
    @Test
    void aNamespaceCreateThatKeepsLosingIsUnavailable() {
      LogCatalog catalog = memlog(LocalCatalogMode.MEMLOG, BY_NAMESPACE);
      LogCatalog other = memlog(LocalCatalogMode.MEMLOG, BY_NAMESPACE);
      int[] siblings = {0};

      Throwable thrown = raced(catalog,
          () -> other.createNamespace(Namespace.of("s" + siblings[0]++)),
          () -> catalog.createNamespace(ns));

      assertThat(thrown).isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
      assertThat(catalog.namespaceExists(ns)).isFalse();
    }

    /**
     * A namespace drop that each attempt finds the namespace's children changed before: a table
     * created and dropped again, which leaves the namespace empty.
     */
    @Test
    void aNamespaceDropThatKeepsLosingIsUnavailable() {
      LogCatalog catalog = memlog(LocalCatalogMode.MEMLOG);
      catalog.createNamespace(ns);
      LogCatalog other = memlog(LocalCatalogMode.MEMLOG);
      int[] changes = {0};

      Throwable thrown = raced(catalog,
          () -> {
            TableIdentifier sibling = TableIdentifier.of(ns, "s" + changes[0]++);
            other.createTable(sibling, SCHEMA);
            other.dropTable(sibling);
          },
          () -> catalog.dropNamespace(ns));

      assertThat(thrown).isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
      assertThat(catalog.namespaceExists(ns)).isTrue();
    }

    /**
     * A namespace drop that each attempt finds the namespace's properties changed before lands: a
     * drop reads the version of the namespace's children, not of its properties.
     */
    @Test
    void aNamespaceDropRacedByPropertyChangesLands() {
      LogCatalog catalog = memlog(LocalCatalogMode.MEMLOG);
      catalog.createNamespace(ns);
      LogCatalog other = memlog(LocalCatalogMode.MEMLOG);
      int[] changes = {0};

      Throwable thrown = raced(catalog,
          () -> other.setProperties(ns, Map.of("k", "v" + changes[0]++)),
          () -> catalog.dropNamespace(ns));

      assertThat(thrown).isNull();
      assertThat(changes[0]).isEqualTo(1);
      assertThat(catalog.namespaceExists(ns)).isFalse();
    }

    /** A versioned property change that each attempt finds another landed before. */
    @Test
    void aPropertyChangeThatKeepsLosingIsUnavailable() {
      LogCatalog catalog = memlog(LocalCatalogMode.MEMLOG);
      catalog.createNamespace(ns);
      LogCatalog other = memlog(LocalCatalogMode.MEMLOG);
      int[] changes = {0};

      Throwable thrown = raced(catalog,
          () -> other.setProperties(ns, Map.of("k", "v" + changes[0]++)),
          () -> catalog.removeProperties(ns, Set.of("k")));

      assertThat(thrown).isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
      assertThat(catalog.loadNamespaceMetadata(ns)).containsKey("k");
    }

    /**
     * A property change by key that each attempt finds another of its key landed before lands at
     * its first: it reads nothing of its namespace but that it exists (docs/SPEC.md "Property
     * Changes"), and applies after the other, in log order.
     */
    @Test
    void aPropertyChangeByKeyRacedByPropertyChangesLands() {
      LogCatalog catalog = memlog(LocalCatalogMode.MEMLOG,
          Map.of(LogCatalogProperties.PROPERTY_MERGE, "true"));
      catalog.createNamespace(ns);
      LogCatalog other = memlog(LocalCatalogMode.MEMLOG);
      int[] changes = {0};

      Throwable thrown = raced(catalog,
          () -> other.setProperties(ns, Map.of("k", "v" + changes[0]++)),
          () -> catalog.removeProperties(ns, Set.of("k")));

      assertThat(thrown).isNull();
      assertThat(changes[0]).isEqualTo(1);
      assertThat(catalog.loadNamespaceMetadata(ns)).doesNotContainKey("k");
    }

    /** A rename, and a drop, of a table that each attempt finds changed. */
    @Test
    void aRenameAndADropThatKeepLosingAreUnavailable() {
      LogCatalog catalog = memlog(LocalCatalogMode.MEMLOG);
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA);
      LogCatalog other = memlog(LocalCatalogMode.MEMLOG);
      int[] changes = {0};
      Runnable change =
          () -> other.loadTable(t).updateProperties().set("k", "v" + changes[0]++).commit();
      TableIdentifier u = TableIdentifier.of(ns, "u");

      assertThat(raced(catalog, change, () -> catalog.renameTable(t, u)))
          .isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
      assertThat(raced(catalog, change, () -> catalog.dropTable(t, false)))
          .isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
      assertThat(catalog.tableExists(t)).isTrue();
      assertThat(catalog.tableExists(u)).isFalse();
    }

    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    /** A catalog "c" over this test's store, on its shared log, in {@code mode}. */
    private LogCatalog memlog(LocalCatalogMode mode) {
      return memlog(mode, Map.of());
    }

    /** As {@link #memlog(LocalCatalogMode)}, with {@code extra} properties. */
    private LogCatalog memlog(LocalCatalogMode mode, Map<String, String> extra) {
      Map<String, String> properties = new HashMap<>(extra);
      properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
      return mode.catalog(io, WAREHOUSE, "c", properties);
    }

    /**
     * What {@code operation} of {@code catalog} throws, while {@code change} lands before each of
     * its appends to its shared log (and nothing if it returns).
     */
    private Throwable raced(LogCatalog catalog, Runnable change, Runnable operation) {
      return TestCatalogRegressions.raced(io, change, operation);
    }
  }

  /**
   * Creates by name ({@code fileio.catalog.create.condition} name, the default): a create's
   * record requires its namespace to exist with the removals its writer read and its name free,
   * so creates of different names in one namespace commit together, while a create whose name was
   * taken and freed again before its record landed never applies (S2: the commit loop reports a
   * record rejected after one read, and on a log of blind appends a copy of it may land later).
   */
  @Nested
  class CreatesByName {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    /** Eight writers create eight tables in one namespace at once ({@link #eightCreates}). */
    @Test
    void eightWritersInOneNamespaceAllCreate() throws Exception {
      Map<TableIdentifier, Throwable> outcomes = eightCreates(io, ns, i -> Map.of());
      LogCatalog reader = memlogReader(io);
      outcomes.forEach((table, outcome) -> {
        assertThat(outcome).as("%s", table).isInstanceOf(Created.class);
        assertThat(reader.tableExists(table)).as("%s", table).isTrue();
      });
    }

    /**
     * Half the eight writers bind by name and half by the namespace's version: those by name all
     * create; those by namespace lose to every landing since their read, and may run out of
     * attempts, but none is told a table that does not exist exists.
     */
    @Test
    void eightWritersOfBothConditions() throws Exception {
      Map<TableIdentifier, Throwable> outcomes =
          eightCreates(io, ns, i -> i % 2 == 0 ? Map.of() : BY_NAMESPACE);
      LogCatalog reader = memlogReader(io);
      outcomes.forEach((table, outcome) -> {
        boolean byName = Integer.parseInt(table.name().substring(1)) % 2 == 0;
        if (byName) {
          assertThat(outcome).as("%s, by name", table).isInstanceOf(Created.class);
        }
        if (outcome instanceof Created) {
          assertThat(reader.tableExists(table)).as("%s, created", table).isTrue();
        } else {
          assertThat(outcome).as("%s", table)
              .isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
          assertThat(reader.tableExists(table)).as("%s, not created", table).isFalse();
        }
      });
    }

    /**
     * A create of t staged on a read, then another writer creates t and drops it, then the staged
     * record lands: rejected, though t is free where it lands, and t stays absent. On one object
     * the commit loop rejects it on its read after the lost race; on a shared log and on Append
     * Blobs its record lands, and replay rejects it.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "MEMLOG_TM", "AZLOG"})
    void aCreateWhoseNameWasTakenAndFreedNeverApplies(LocalCatalogMode mode) {
      LogCatalog writer = mode.catalog(io, WAREHOUSE, "c", Map.of());
      writer.createNamespace(ns);
      CatalogMutation staged = new CatalogMutation(writer.log().read())
          .createTable(t, WAREHOUSE + "/ns/t/metadata/staged.metadata.json");
      LogCatalog other = mode.catalog(io, WAREHOUSE, "c", Map.of());
      other.createTable(t, SCHEMA);
      assertThat(other.dropTable(t, true)).isTrue();
      int landed = mode.sharedLog ? sharedLog().records().size() : -1;

      assertThatThrownBy(() -> staged.commit(writer.log()))
          .isInstanceOf(CommitFailedException.class);

      if (mode.sharedLog) {
        assertThat(sharedLog().records()).as("records, the staged one among them")
            .hasSize(landed + 1);
      }
      assertThat(mode.catalog(io, WAREHOUSE, "c", Map.of()).tableExists(t)).isFalse();
      mode.assertCommitPolicy(io);
    }

    /** On a shared log, a copy of the rejected record appended later still changes nothing. */
    @Test
    void aLateCopyOfTheRejectedRecordChangesNothing() {
      LogCatalog writer = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
      writer.createNamespace(ns);
      CatalogMutation staged = new CatalogMutation(writer.log().read())
          .createTable(t, WAREHOUSE + "/ns/t/metadata/staged.metadata.json");
      writer.createTable(t, SCHEMA);
      assertThatThrownBy(() -> staged.commit(writer.log()))
          .isInstanceOf(AlreadyExistsException.class);
      byte[] rejected = sharedLog().records().get(sharedLog().records().size() - 1);
      writer.dropTable(t, true);

      sharedLog().append(rejected, null);

      assertThat(LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of()).tableExists(t))
          .isFalse();
    }

    /**
     * A create whose read a sibling's drop invalidates before its record lands (the namespace's
     * removals moved) is staged again on a fresh read, and lands.
     */
    @ParameterizedTest
    @EnumSource(names = {"MEMLOG", "MEMLOG_TM"})
    void aCreateASiblingsDropInvalidatedLandsOnAFreshRead(LocalCatalogMode mode) {
      // no compaction, whose GC record is an append too
      Map<String, String> uncompacted = Map.of(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", uncompacted);
      catalog.createNamespace(ns);
      LogCatalog other = mode.catalog(io, WAREHOUSE, "c", uncompacted);
      TableIdentifier sibling = TableIdentifier.of(ns, "s");
      other.createTable(sibling, SCHEMA);
      int[] appends = {0};

      Throwable thrown = raced(io, () -> {
        if (appends[0]++ == 0) {
          other.dropTable(sibling, true);
        }
      }, () -> catalog.createTable(t, SCHEMA));

      assertThat(thrown).isNull();
      assertThat(appends[0]).as("the create's appends").isEqualTo(2);
      assertThat(catalog.tableExists(t)).isTrue();
      assertThat(catalog.tableExists(sibling)).isFalse();
    }

    /**
     * Writers of both conditions on one catalog: a create by name bumps the namespace's version,
     * so a create by namespace staged before it lands is rejected; a create by namespace leaves
     * the removals alone, so a create by name of another name staged before it lands applies; a
     * namespace's drop staged before a create by name lands is rejected, as the namespace is not
     * empty then; and a create by name staged before the namespace's drop never applies.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "MEMLOG"})
    void writersOfBothConditionsShareACatalog(LocalCatalogMode mode) {
      LogCatalog byName = mode.catalog(io, WAREHOUSE, "c", Map.of());
      LogCatalog byNamespace = mode.catalog(io, WAREHOUSE, "c", BY_NAMESPACE);
      byName.createNamespace(ns);
      TableIdentifier u = TableIdentifier.of(ns, "u");
      TableIdentifier v = TableIdentifier.of(ns, "v");

      CatalogMutation serial =
          new CatalogMutation(byNamespace.log().read(), CatalogMutation.CreateCondition.NAMESPACE)
              .createTable(u, WAREHOUSE + "/ns/u/metadata/staged.metadata.json");
      byName.createTable(t, SCHEMA);
      assertThatThrownBy(() -> serial.commit(byNamespace.log()))
          .isInstanceOf(CommitFailedException.class);

      CatalogMutation relaxed =
          new CatalogMutation(byName.log().read(), CatalogMutation.CreateCondition.NAME)
              .createTable(v, WAREHOUSE + "/ns/v/metadata/staged.metadata.json");
      byNamespace.createTable(u, SCHEMA);
      relaxed.commit(byName.log());
      assertThat(byName.listTables(ns)).containsExactlyInAnyOrder(t, u, v);

      Namespace empty = Namespace.of("empty");
      byName.createNamespace(empty);
      CatalogMutation drop = new CatalogMutation(byNamespace.log().read()).dropNamespace(empty);
      CatalogMutation late = new CatalogMutation(byName.log().read())
          .createTable(TableIdentifier.of(empty, "w"), WAREHOUSE + "/empty/w/staged.metadata.json");
      byName.createTable(TableIdentifier.of(empty, "x"), SCHEMA);
      assertThatThrownBy(() -> drop.commit(byNamespace.log()))
          .isInstanceOf(CommitFailedException.class);
      byName.dropTable(TableIdentifier.of(empty, "x"), true);
      assertThat(byNamespace.dropNamespace(empty)).isTrue();
      assertThatThrownBy(() -> late.commit(byName.log())).isInstanceOf(CommitFailedException.class);
      assertThat(byName.namespaceExists(empty)).isFalse();
    }

    /** A namespace create and a rename by name: siblings do not conflict, a freed name does. */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "MEMLOG"})
    void namespaceCreatesAndRenamesBindByName(LocalCatalogMode mode) {
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      LogCatalog other = mode.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA);
      TableIdentifier u = TableIdentifier.of(ns, "u");

      CatalogMutation child = new CatalogMutation(catalog.log().read())
          .createNamespace(Namespace.of("ns", "a"));
      CatalogMutation rename = new CatalogMutation(catalog.log().read()).renameTable(t, u);
      other.createNamespace(Namespace.of("ns", "b"));
      other.createTable(TableIdentifier.of(ns, "s"), SCHEMA);
      child.commit(catalog.log());
      rename.commit(catalog.log());
      assertThat(catalog.listNamespaces(ns))
          .containsExactlyInAnyOrder(Namespace.of("ns", "a"), Namespace.of("ns", "b"));
      assertThat(catalog.tableExists(u)).isTrue();

      // A child namespace created and dropped since: the namespace create's record never applies
      CatalogMutation again = new CatalogMutation(catalog.log().read())
          .createNamespace(Namespace.of("ns", "c"));
      other.createNamespace(Namespace.of("ns", "c"));
      other.dropNamespace(Namespace.of("ns", "c"));
      assertThatThrownBy(() -> again.commit(catalog.log()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(catalog.namespaceExists(Namespace.of("ns", "c"))).isFalse();
    }

    private InMemorySharedLog sharedLog() {
      return LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
    }
  }

  /**
   * Bug 108 (txn can't drop table and namespace): a catalog transaction that dropped every table
   * of a namespace, or renamed them out of it, and then dropped the namespace was refused with
   * NamespaceNotEmptyException: staging the namespace's drop counted as its children the tables
   * the transaction drops and those it renames out. Iceberg's transaction allows it, as a serial
   * run of the same calls does. The record drops the namespace after its tables; a create in the
   * namespace that lands before the record fails it (the namespace's version moved), and the
   * transaction run again finds the namespace not empty.
   */
  @Nested
  class ATransactionThatEmptiesANamespaceAndDropsIt {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");
    private final TableIdentifier u = TableIdentifier.of(ns, "u");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "APPEND_TM", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void dropsItsTablesThenTheNamespace(LocalCatalogMode mode) {
      LogCatalog catalog = catalog(io, mode);
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA);
      catalog.createTable(u, SCHEMA);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(t, true)).isTrue();
      assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      assertThat(namespaces(txn).dropNamespace(ns)).isTrue();
      txn.commitTransaction();

      LogCatalog reader = catalog(io, mode);
      assertThat(reader.namespaceExists(ns)).isFalse();
      assertThat(reader.tableExists(t)).isFalse();
      assertThat(reader.tableExists(u)).isFalse();
      mode.assertCommitPolicy(io);
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "APPEND_TM", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void renamesOneOutDropsOneThenTheNamespace(LocalCatalogMode mode) {
      LogCatalog catalog = catalog(io, mode);
      Namespace other = Namespace.of("other");
      TableIdentifier moved = TableIdentifier.of(other, "t");
      catalog.createNamespace(ns);
      catalog.createNamespace(other);
      catalog.createTable(t, SCHEMA).newFastAppend().appendFile(dataFile("t1")).commit();
      catalog.createTable(u, SCHEMA);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(t, moved);
      assertThat(txn.asCatalog().dropTable(u, true)).isTrue();
      assertThat(namespaces(txn).dropNamespace(ns)).isTrue();
      txn.commitTransaction();

      LogCatalog reader = catalog(io, mode);
      assertThat(reader.namespaceExists(ns)).isFalse();
      assertThat(reader.listNamespaces()).containsExactly(other);
      assertThat(reader.listTables(other)).containsExactly(moved);
      assertThat(dataFiles(reader.loadTable(moved))).containsExactly("mem:///data/t1.parquet");
      mode.assertCommitPolicy(io);
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "APPEND_TM", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void dropsAChildNamespaceThenItsParent(LocalCatalogMode mode) {
      LogCatalog catalog = catalog(io, mode);
      Namespace child = Namespace.of("ns", "c");
      TableIdentifier inChild = TableIdentifier.of(child, "t");
      catalog.createNamespace(ns);
      catalog.createNamespace(child);
      catalog.createTable(t, SCHEMA);
      catalog.createTable(inChild, SCHEMA);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(inChild, true)).isTrue();
      assertThat(namespaces(txn).dropNamespace(child)).isTrue();
      assertThat(txn.asCatalog().dropTable(t, true)).isTrue();
      assertThat(namespaces(txn).dropNamespace(ns)).isTrue();
      txn.commitTransaction();

      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listNamespaces()).isEmpty();
      assertThat(reader.namespaceExists(child)).isFalse();
      assertThat(reader.tableExists(t)).isFalse();
      assertThat(reader.tableExists(inChild)).isFalse();
      mode.assertCommitPolicy(io);
    }

    /**
     * Another writer creates a table in the namespace just before the transaction's record is
     * written: the record does not apply, and the table stays. Staged again on the read it was
     * rejected on (its drops are writes that read nothing), the commit finds the namespace not
     * empty there, as the transaction run again does.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "APPEND_TM", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void aCreateInTheNamespaceBeforeTheRecordFailsIt(LocalCatalogMode mode) {
      LogCatalog catalog = catalog(io, mode);
      LogCatalog sibling = catalog(io, mode);
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(t, true)).isTrue();
      assertThat(namespaces(txn).dropNamespace(ns)).isTrue();
      boolean[] raced = {false};
      beforeTheNextWrite(io, mode, () -> {
        raced[0] = true;
        sibling.createTable(u, SCHEMA);
      });
      try {
        assertThatThrownBy(txn::commitTransaction).isInstanceOf(NamespaceNotEmptyException.class);
      } finally {
        noHooks(io, mode);
      }

      assertThat(raced[0]).as("the create landed just before the record").isTrue();
      assertThat(catalog.log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = catalog(io, mode);
      assertThat(reader.namespaceExists(ns)).isTrue();
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(t, u);
      assertThat(reader.loadTable(u).schema().asStruct()).isEqualTo(SCHEMA.asStruct());

      CatalogTransaction again =
          reader.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(again.asCatalog().dropTable(t, true)).isTrue();
      assertThatThrownBy(() -> namespaces(again).dropNamespace(ns))
          .isInstanceOf(NamespaceNotEmptyException.class);
      mode.assertCommitPolicy(io);
    }

    /**
     * Another writer creates a table in the namespace after the transaction's last load and
     * before its commit, which stages on the transaction's read (docs/CATALOG_TRANSACTIONS.md "One
     * read"): its record's drop of the namespace, conditioned on the namespace's version, is
     * rejected where it lands, and staged again on the read it was rejected on, where the
     * namespace is not empty; and where the catalog has read the create since, the commit stages
     * on that read, and finds the namespace not empty there.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "MEMLOG"})
    void aCreateInTheNamespaceBeforeTheCommitFindsItNotEmpty(LocalCatalogMode mode) {
      LogCatalog catalog = catalog(io, mode);
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA);

      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(t, true)).isTrue();
      assertThat(namespaces(txn).dropNamespace(ns)).isTrue();
      catalog(io, mode).createTable(u, SCHEMA);

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(NamespaceNotEmptyException.class);
      assertThat(catalog.log().counts().conflictReasons()).containsOnlyKeys("namespace: version");
      assertThat(catalog(io, mode).listTables(ns)).containsExactlyInAnyOrder(t, u);

      TableIdentifier v = TableIdentifier.of(ns, "v");
      CatalogTransaction seen =
          catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(seen.asCatalog().dropTable(t, true)).isTrue();
      assertThat(seen.asCatalog().dropTable(u, true)).isTrue();
      assertThat(namespaces(seen).dropNamespace(ns)).isTrue();
      catalog(io, mode).createTable(v, SCHEMA);
      assertThat(catalog.tableExists(v)).as("the catalog reads the create").isTrue();

      assertThatThrownBy(seen::commitTransaction).isInstanceOf(NamespaceNotEmptyException.class);
      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(t, u, v);
    }

    private org.apache.iceberg.catalog.SupportsNamespaces namespaces(CatalogTransaction txn) {
      return (org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog();
    }
  }

  /**
   * A namespace's tables go under its default location, {@code <warehouse>/<levels...>}, and a
   * FileIOCatalog keeps its log in the object {@code <warehouse>/catalog}: a top-level namespace
   * named {@code catalog} would put its tables under the object's path, which on a store with
   * directories (ADLS with a hierarchical namespace) cannot be a file and a directory at once.
   * The catalog refuses a namespace whose default location is the object's, or under it, however
   * it would be created (directly, as a missing ancestor, in a catalog transaction), and a table
   * without a location of its own whose default location is.
   */
  @Nested
  class TheNamespaceNamedCatalog {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace named = Namespace.of("catalog");

    /** A catalog at {@code location} (null: {@code <warehouse>/catalog}), with {@code extra}. */
    private FileIOCatalog fileIOCatalog(String location, Map<String, String> extra) {
      Map<String, String> properties = new HashMap<>(extra);
      properties.put(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE);
      properties.put(LogCatalogProperties.RACE_MIN_WAIT_MS, "0");
      FileIOCatalog catalog = new FileIOCatalog("c", location, io, new HashMap<>());
      catalog.initialize("c", properties);
      return catalog;
    }

    @Test
    void isRefused() {
      FileIOCatalog catalog = fileIOCatalog(null, Map.of());

      assertThatThrownBy(() -> catalog.createNamespace(named))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(WAREHOUSE + "/catalog");
      // as the missing ancestor of the namespace created
      assertThatThrownBy(() -> catalog.createNamespace(Namespace.of("catalog", "x")))
          .isInstanceOf(IllegalArgumentException.class);
      assertThat(catalog.listNamespaces()).isEmpty();

      // names whose locations are elsewhere
      catalog.createNamespace(Namespace.of("catalogs"));
      catalog.createNamespace(Namespace.of("x", "catalog"));
      catalog.createTable(TableIdentifier.of("catalogs", "catalog"), SCHEMA);
      assertThat(catalog.listNamespaces())
          .containsExactlyInAnyOrder(Namespace.of("catalogs"), Namespace.of("x"));
    }

    @Test
    void isRefusedInACatalogTransaction() {
      FileIOCatalog catalog = fileIOCatalog(null, Map.of());
      for (Namespace refused : List.of(named, Namespace.of("catalog", "x"))) {
        CatalogTransaction txn =
            catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
        org.apache.iceberg.catalog.SupportsNamespaces txc =
            (org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog();
        txc.createNamespace(Namespace.of("ok"));
        txc.createNamespace(refused);
        assertThatThrownBy(txn::commitTransaction)
            .as("%s", refused)
            .isInstanceOf(IllegalArgumentException.class);
      }
      assertThat(catalog.listNamespaces()).isEmpty();
    }

    /**
     * A catalog given another location: its namespace {@code catalog} is free, and a namespace or
     * table whose default location is the object's is refused.
     */
    @Test
    void ofACatalogElsewhereIsFree() {
      FileIOCatalog catalog = fileIOCatalog(WAREHOUSE + "/ns/catalog", Map.of());
      catalog.createNamespace(named);
      catalog.createNamespace(Namespace.of("ns"));

      assertThatThrownBy(() -> catalog.createNamespace(Namespace.of("ns", "catalog")))
          .isInstanceOf(IllegalArgumentException.class);
      TableIdentifier table = TableIdentifier.of("ns", "catalog");
      assertThatThrownBy(() -> catalog.createTable(table, SCHEMA))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(WAREHOUSE + "/ns/catalog");
      assertThat(catalog.tableExists(table)).isFalse();

      // with a location of its own, the table is created
      assertThat(catalog.buildTable(table, SCHEMA).withLocation(WAREHOUSE + "/tables/catalog")
          .create().location()).isEqualTo(WAREHOUSE + "/tables/catalog");
    }

    /** With unique table locations, a table's default location is never the object's. */
    @Test
    void aTableWithAUniqueLocationIsCreated() {
      FileIOCatalog catalog = fileIOCatalog(WAREHOUSE + "/ns/catalog",
          Map.of(CatalogProperties.UNIQUE_TABLE_LOCATION, "true"));
      catalog.createNamespace(Namespace.of("ns"));
      TableIdentifier table = TableIdentifier.of("ns", "catalog");

      assertThat(catalog.createTable(table, SCHEMA).location())
          .startsWith(WAREHOUSE + "/ns/catalog-");
    }

    /** A LogCatalog over another log keeps no object among its tables: every name is free. */
    @Test
    void ofALogElsewhereIsFree() {
      LogCatalog catalog = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(named);
      catalog.createTable(TableIdentifier.of(named, "t"), SCHEMA);
      assertThat(catalog.loadTable(TableIdentifier.of(named, "t")).location())
          .isEqualTo(WAREHOUSE + "/catalog/t");
    }
  }

  /**
   * Bug 109 (namespace properties map shared): a transaction that created a namespace kept the
   * properties map it was given as the namespace's, and a later change of the namespace's
   * properties in the transaction merged into that map: a catalog transaction that created a
   * namespace and then set or removed its properties failed with UnsupportedOperationException
   * (Iceberg's transaction hands the catalog immutable maps), and a caller's mutable map was
   * changed under it.
   */
  @Nested
  class PropertiesOfANamespaceATransactionCreates {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace ns = Namespace.of("ns");

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "MEMLOG"})
    void changeInACatalogTransaction(LocalCatalogMode mode) {
      LogCatalog catalog = catalog(io, mode);
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      org.apache.iceberg.catalog.SupportsNamespaces txc =
          (org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog();
      txc.createNamespace(ns, Map.of("a", "1", "b", "2"));
      txc.setProperties(ns, Map.of("c", "3"));
      txc.removeProperties(ns, Set.of("a"));
      txn.commitTransaction();

      assertThat(catalog(io, mode).loadNamespaceMetadata(ns))
          .isEqualTo(Map.of("b", "2", "c", "3"));
    }

    @Test
    void leaveTheCallersMapAlone() {
      CatalogLog log = log(io, APPEND);
      Map<String, String> given = new HashMap<>(Map.of("a", "1"));
      Map<String, String> removal = new HashMap<>();
      removal.put("a", null);

      CatalogMutation txn = new CatalogMutation(log.empty())
          .createNamespace(ns, given)
          .updateProperties(ns, new HashMap<>(Map.of("b", "2")))
          .updateProperties(ns, removal);
      txn.commit(log);

      assertThat(given).isEqualTo(Map.of("a", "1"));
      assertThat(log.read().state().namespaceProperties(ns)).isEqualTo(Map.of("b", "2"));
    }
  }

  /**
   * Bug 110 (merge deleted logged metadata files): after a commit, a table's operations deleted
   * the metadata files ({@code write.metadata.delete-after-commit.enabled}) that the metadata log
   * of the version the commit read names and that of the metadata it wrote does not. An inline
   * delta that merged onto a changed table lands with the metadata log replay keeps, which can
   * hold more: here another writer raised {@code write.metadata.previous-versions-max} before the
   * delta, built under the old bound, landed, and the writer deleted a metadata file the landed
   * table's log still names. It now deletes only what the read version's log names and the landed
   * table's does not. Found by the 2026-11-17 design review (F8).
   */
  @Nested
  class MetadataFilesDeletedAfterAMergedCommit {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    private org.apache.iceberg.TableMetadata metadata(Table table) {
      return ((org.apache.iceberg.HasTableOperations) table).operations().current();
    }

    /** The files of {@code metadata}'s log that are not inline and do not exist. */
    private List<String> missing(org.apache.iceberg.TableMetadata metadata) {
      List<String> missing = new ArrayList<>();
      for (org.apache.iceberg.TableMetadata.MetadataLogEntry entry : metadata.previousFiles()) {
        if (!entry.file().startsWith("inline://") && io.bytes(entry.file()) == null) {
          missing.add(entry.file());
        }
      }
      return missing;
    }

    @Test
    void areThoseTheLandedTablesLogDrops() {
      // A pointer table with four metadata files in its log, then a commit that takes it inline
      LogCatalog pointer = LocalCatalogMode.APPEND.catalog(io, WAREHOUSE, "c", Map.of());
      pointer.createNamespace(Namespace.of("ns"));
      Table table = pointer.createTable(t, SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(),
          Map.of(org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
              org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "2"));
      for (int i = 0; i < 4; i++) {
        table.newFastAppend().appendFile(file("p" + i)).commit();
      }
      LogCatalog x = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", Map.of());
      LogCatalog y = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", Map.of());
      x.loadTable(t).newFastAppend().appendFile(file("i0")).commit();
      assertThat(missing(metadata(x.loadTable(t)))).isEmpty();

      // Y's append, under the bound of 2, lands after X raised it to 10, and merges
      Table stale = y.loadTable(t);
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (location.equals(CATALOG) && !raced[0]) {
          raced[0] = true;
          x.loadTable(t).updateProperties()
              .set(org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "10")
              .commit();
        }
        return Fault.NONE;
      });
      try {
        stale.newFastAppend().appendFile(file("y")).commit();
      } finally {
        io.injectFaults((location, strategy) -> Fault.NONE);
      }

      assertThat(raced[0]).isTrue();
      assertThat(y.log().counts().conflictReasons()).as("Y's append merged").isEmpty();
      org.apache.iceberg.TableMetadata landed =
          metadata(LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(t));
      assertThat(landed.snapshots()).hasSize(6);
      assertThat(landed.properties())
          .containsEntry(org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "10");
      assertThat(missing(landed))
          .as("metadata files the landed table's log names")
          .isEmpty();
    }
  }

  /**
   * Bug 117 (merged expiry cleans stale base): an expiry merged onto a table changed since its
   * writer read it ({@code fileio.catalog.expiry.merge}), and its writer then cleaned up files as
   * Iceberg's RemoveSnapshots does, from the table it read to the table after its commit. If
   * another writer's expiry had removed snapshots in between, keeping their files ({@code
   * cleanExpiredFiles(false)}), the cleanup took those snapshots for its own and deleted their
   * files: a manifest list, a manifest, a data file a later snapshot deleted. An expiry no longer
   * merges past another removal of snapshots (it reads snapshot removal, {@code concern: snapshot
   * removal}), and Iceberg's retry cleans up from a fresh read. It still merges past commits that
   * add snapshots. Found by the 2026-11-17 design review's oracle gap plan (V1).
   */
  @Nested
  class AnExpiryAfterAnotherExpiry {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    /** A data file {@code name} that exists, so a cleanup's deletion of it shows. */
    private org.apache.iceberg.DataFile written(String name) {
      String path = "mem:///data/" + name + ".parquet";
      try (PositionOutputStream out = io.newOutputFile(path).createOrOverwrite()) {
        out.write(new byte[10]);
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
          .withPath(path)
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
    }

    /**
     * Y reads S1, S2 and S3; X expires S2 keeping its files, and lands; Y expires S1 cleaning up.
     * S2's own files (its list, its manifest, the data file S3 deleted) must survive, as they do
     * when Iceberg retries Y's expiry on a fresh read.
     */
    @ParameterizedTest(name = "expiry.merge={0}")
    @ValueSource(booleans = {true, false})
    void keepsTheFilesTheOtherKept(boolean merge) {
      Map<String, String> properties =
          Map.of(LogCatalogProperties.EXPIRY_MERGE, String.valueOf(merge));
      LogCatalog x = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", properties);
      x.createNamespace(Namespace.of("ns"));
      Table table = x.createTable(t, SCHEMA);
      org.apache.iceberg.DataFile f2 = written("f2");
      table.newFastAppend().appendFile(written("f1")).commit();
      long s1 = table.currentSnapshot().snapshotId();
      table.newFastAppend().appendFile(f2).commit();
      org.apache.iceberg.Snapshot s2 = table.currentSnapshot();
      table.newDelete().deleteFile(f2).commit();
      long s3 = table.currentSnapshot().snapshotId();
      Set<String> s3Manifests = new HashSet<>();
      table.currentSnapshot().allManifests(io).forEach(m -> s3Manifests.add(m.path()));
      List<String> s2Own = new ArrayList<>();
      s2Own.add(s2.manifestListLocation());
      s2.allManifests(io).stream().map(ManifestFile::path)
          .filter(path -> !s3Manifests.contains(path)).forEach(s2Own::add);
      s2Own.add(f2.location());
      assertThat(s2Own).hasSize(3).allMatch(file -> io.bytes(file) != null);

      LogCatalog y = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", properties);
      Table stale = y.loadTable(t);
      boolean[] raced = {false};
      io.injectFaults((location, strategy) -> {
        if (location.equals(CATALOG) && !raced[0]) {
          raced[0] = true;
          x.loadTable(t).expireSnapshots().expireSnapshotId(s2.snapshotId())
              .cleanExpiredFiles(false).commit();
        }
        return Fault.NONE;
      });
      try {
        stale.expireSnapshots().expireSnapshotId(s1).commit();
      } finally {
        io.injectFaults((location, strategy) -> Fault.NONE);
      }

      assertThat(raced[0]).isTrue();
      Table landed = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", properties)
          .loadTable(t);
      assertThat(landed.snapshots()).extracting(org.apache.iceberg.Snapshot::snapshotId)
          .containsExactly(s3);
      assertThat(s2Own).as("S2's own files, which X's expiry kept")
          .allMatch(file -> io.bytes(file) != null);
      if (merge) {
        assertThat(y.log().counts().conflictReasons())
            .containsExactly(Map.entry("concern: snapshot removal", 1L));
      }
    }
  }

  /**
   * Bug 120 (schema change escaped read witness): a serializable catalog transaction's scan of a
   * branch reads with the table's current schema, but its read was judged by its ref alone: at
   * its commit's read by the snapshot the ref names ({@code TableRead.unchangedIn}), and where its
   * record lands by the ref's advance and reset stamps (the read witness of {@code
   * concern-vector} and the encodings built on it). A schema change (a column renamed, dropped and
   * added again, or promoted) changes what the scan read and leaves the ref where it was, so write
   * skew went through the schema: R scans T and appends to U; W scans U and changes T's schema,
   * and commits first; R was admitted too, though it read T before W changed it and W read U
   * before R appended to it, a cycle no serial order has. A scan read now also reads the schema it
   * resolved: the commit's read compares it ({@code read: schema}), and a read witness reads the
   * schema concern ({@code concern: schema}). Found by the 2026-11-17 design review (C4).
   */
  @Nested
  class ASchemaChangeToATableATransactionScanned {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final TableIdentifier u = TableIdentifier.of("ns", "u");
    private final Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.IntegerType.get()),
        Types.NestedField.optional(2, "data", Types.StringType.get()));
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    @ParameterizedTest(name = "{0}, W commits {1}, {2}")
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#schemaChangesToARead")
    void failsTheTransaction(String encoding, String when, String change) {
      Map<String, String> properties = Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      LogCatalog r = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);
      r.createNamespace(Namespace.of("ns"));
      r.createTable(t, schema).newFastAppend().appendFile(file("t1")).commit();
      r.createTable(u, schema).newFastAppend().appendFile(file("u1")).commit();
      LogCatalog w = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);

      // R scans T and appends to U; W scans U and changes T's schema
      CatalogTransaction rTxn =
          r.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      rTxn.asCatalog().loadTable(t).newScan().planFiles();
      rTxn.asCatalog().loadTable(u).newFastAppend().appendFile(file("r")).commit();
      CatalogTransaction wTxn =
          w.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      wTxn.asCatalog().loadTable(u).newScan().planFiles();
      org.apache.iceberg.UpdateSchema update = wTxn.asCatalog().loadTable(t).updateSchema();
      switch (change) {
        case "rename":
          update.renameColumn("data", "payload");
          break;
        case "drop and add":
          update.deleteColumn("data").addColumn("data", Types.StringType.get());
          break;
        default:
          update.updateColumn("id", Types.LongType.get());
      }
      update.commit();

      Throwable failure;
      if (when.equals("before R's commit")) {
        wTxn.commitTransaction();
        failure = org.assertj.core.api.Assertions.catchThrowable(rTxn::commitTransaction);
      } else {
        boolean[] raced = {false};
        io.injectFaults((location, strategy) -> {
          if (location.equals(CATALOG) && !raced[0]) {
            raced[0] = true;
            wTxn.commitTransaction();
          }
          return Fault.NONE;
        });
        try {
          failure = org.assertj.core.api.Assertions.catchThrowable(rTxn::commitTransaction);
        } finally {
          io.injectFaults((location, strategy) -> Fault.NONE);
        }
        assertThat(raced[0]).isTrue();
      }

      LogCatalog reader = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);
      assertThat(reader.loadTable(t).schema().asStruct())
          .as("W's schema change landed")
          .isNotEqualTo(schema.asStruct());
      assertThat(failure)
          .as("R, whose scan of T's main read the schema W changed")
          .isInstanceOf(CommitFailedException.class);
      assertThat(reader.loadTable(u).snapshots()).as("U, without R's append").hasSize(1);
    }
  }

  /** The encodings, the points W commits at, and W's schema changes of Bug 120's cycle. */
  static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
      schemaChangesToARead() {
    List<org.junit.jupiter.params.provider.Arguments> cases = new ArrayList<>();
    for (String encoding : List.of(LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
        ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME)) {
      for (String when : List.of("before R's commit", "as R's record is written")) {
        for (String change : List.of("rename", "drop and add", "promote")) {
          cases.add(org.junit.jupiter.params.provider.Arguments.of(encoding, when, change));
        }
      }
    }
    return cases.stream();
  }

  /**
   * A store that runs {@code racer}, once, as the next metadata file is opened: another writer's
   * commit landing between a commit's staging, which writes the file, and its record.
   */
  static class RacingMetadataWrites extends InMemoryAtomicFileIO {
    volatile Runnable racer = null;

    @Override
    public OutputFile newOutputFile(String path) {
      Runnable race = racer;
      if (race != null && path.endsWith(".metadata.json")) {
        racer = null;
        race.run();
      }
      return super.newOutputFile(path);
    }
  }

  /**
   * Bug 119 (failed attempts leave metadata files): an update that goes to a metadata file (an
   * inline table's that does not fit inline, evicting it; any commit to a pointer table) writes
   * the file, and first a manifest list file for each snapshot whose list the catalog holds,
   * before its record is sent. A record that lost its race left them, named by nothing, and
   * Iceberg retried the commit up to four times, each attempt writing new ones; a catalog
   * transaction's left them the same way. Each operation now hands what it wrote ahead of a commit
   * that definitely failed (its record never takes effect) to the catalog's cleanup, which deletes
   * it off the operation's thread (a direct executor in these suites); a commit whose outcome is
   * unknown keeps them, since its record may name them. Found by the 2026-11-17 design review
   * (F6).
   */
  @Nested
  class FailedAttemptsLeaveNoFiles {

    /** A table of ten fast appends, whose lists an inline-ML catalog holds. */
    private Table tenAppends(LogCatalog catalog) {
      catalog.createNamespace(mixedNs);
      Table table = catalog.createTable(mixed, intSchema);
      for (int i = 0; i < 10; i++) {
        table.newFastAppend().appendFile(dataFile("f" + i)).commit();
      }
      assertThat(table.currentSnapshot().manifestListLocation()).as("inline").isNull();
      return table;
    }

    /**
     * The files of {@code table}'s metadata directory that its metadata does not name: not its
     * metadata file, a file of its metadata log, nor a snapshot's list or manifest.
     */
    private Set<String> unnamed(InMemoryAtomicFileIO io, Table table) {
      org.apache.iceberg.TableMetadata metadata =
          ((org.apache.iceberg.HasTableOperations) table).operations().current();
      Set<String> named = new HashSet<>();
      named.add(metadata.metadataFileLocation());
      metadata.previousFiles().forEach(entry -> named.add(entry.file()));
      for (org.apache.iceberg.Snapshot snapshot : metadata.snapshots()) {
        named.add(snapshot.manifestListLocation());
        snapshot.allManifests(io).forEach(manifest -> named.add(manifest.path()));
      }
      Set<String> files = metadataDirectory(io, table.location());
      files.removeAll(named);
      return files;
    }

    /**
     * The review's confirmation: two writers evict a table of ten inline-ML snapshots at once (the
     * winner's lands as the loser writes its metadata file, after its refresh). The loser's
     * eviction wrote ten lists and a metadata file for a record that lost, and Iceberg's retry, on
     * the table the winner evicted, wrote another metadata file, which landed. The loser's first
     * files are gone; the winner's lists and both landed metadata files remain.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_ML", "MEMLOG_ML", "AZLOG_ML"})
    void aRacingEvictionThatLostDeletesWhatItWrote(LocalCatalogMode mode) {
      RacingMetadataWrites io = new RacingMetadataWrites();
      LogCatalog winner = small(io, mode);
      LogCatalog loser = small(io, mode);
      tenAppends(winner);
      Table first = winner.loadTable(mixed);
      io.racer = () -> first.updateProperties().set("a", bigValue(4096)).commit();

      loser.loadTable(mixed).updateProperties().set("b", bigValue(4096)).commit();

      assertThat(io.racer).as("raced").isNull();
      assertThat(loser.log().counts().conflicts()).as("the loser's first attempt").isEqualTo(1);
      Table read = small(io, mode).loadTable(mixed);
      assertThat(read.properties()).containsKeys("a", "b");
      assertThat(read.currentSnapshot().manifestListLocation()).as("evicted").isNotNull();
      manifestLists(io, read); // each snapshot's list, the winner's, exists
      assertThat(dataFiles(read)).hasSize(10);
      assertThat(unnamed(io, read)).as("files no table names").isEmpty();
    }

    /** As a catalog transaction's eviction loses to a commit landing as it writes its files. */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_ML", "MEMLOG_ML"})
    void aTransactionWhoseEvictionLostDeletesWhatItWrote(LocalCatalogMode mode) {
      RacingMetadataWrites io = new RacingMetadataWrites();
      LogCatalog other = small(io, mode);
      LogCatalog catalog = small(io, mode);
      tenAppends(other);
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(mixed).updateProperties().set("b", bigValue(4096)).commit();
      io.racer = () -> other.loadTable(mixed).newFastAppend().appendFile(dataFile("x")).commit();

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(CommitFailedException.class);

      assertThat(io.racer).as("raced").isNull();
      Table read = small(io, mode).loadTable(mixed);
      assertThat(read.properties()).doesNotContainKey("b");
      assertThat(dataFiles(read)).hasSize(11);
      assertThat(unnamed(io, read)).as("files no table names").isEmpty();
    }

    /**
     * A create whose every attempt conflicted wrote its metadata file once, and named it in each
     * attempt's record: it goes once the create has failed (here a pointer create, which binds
     * its name by the namespace's version, each attempt losing to a sibling's create).
     */
    @Test
    void aCreateThatFailedDeletesItsMetadataFile() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> properties = new HashMap<>(BY_NAMESPACE);
      properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
      LogCatalog catalog = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", properties);
      LogCatalog other = LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", properties);
      catalog.createNamespace(mixedNs);
      String location = WAREHOUSE + "/created";
      int[] sibling = {0};

      Throwable failed = raced(io,
          () -> other.createTable(TableIdentifier.of(mixedNs, "s" + sibling[0]++), intSchema),
          () -> catalog.buildTable(mixed, intSchema).withLocation(location).create());

      assertThat(failed)
          .isInstanceOf(org.apache.iceberg.exceptions.ServiceUnavailableException.class);
      assertThat(catalog.tableExists(mixed)).isFalse();
      assertThat(metadataDirectory(io, location)).as("its metadata file").isEmpty();
    }

    /**
     * A commit whose outcome is unknown keeps what it wrote: its record may name it. Here it
     * landed, and the table loads from the metadata file and lists its eviction wrote.
     */
    @Test
    void anEvictionWhoseOutcomeIsUnknownKeepsWhatItWrote() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = small(io, LocalCatalogMode.APPEND_ML);
      Table table = tenAppends(catalog);
      Set<String> before = metadataDirectory(io, table.location());
      // an eviction writes the manifests whose content the catalog held to their files too
      Set<String> held = heldManifests(catalog, mixed);

      // The eviction lands, but its writer cannot read the catalog back to learn so
      boolean[] landed = {false};
      io.injectFaults((location, strategy) -> {
        if (landed[0] || !location.equals(CATALOG)) {
          return Fault.NONE;
        }
        landed[0] = true;
        return Fault.LANDED_AS_CONFLICT;
      });
      io.injectReadFaults(
          location -> landed[0] && location.equals(CATALOG) ? ReadFault.FAIL : ReadFault.NONE);
      try {
        assertThatThrownBy(() -> table.updateProperties().set("k", bigValue(4096)).commit())
            .isInstanceOf(CommitStateUnknownException.class);
      } finally {
        io.injectFaults((location, strategy) -> Fault.NONE);
        io.injectReadFaults(location -> ReadFault.NONE);
      }

      Table read = small(io, LocalCatalogMode.APPEND_ML).loadTable(mixed);
      assertThat(read.properties()).containsKey("k");
      manifestLists(io, read);
      assertThat(metadataDirectory(io, table.location())).as("ten lists and a metadata file")
          .containsAll(before).containsAll(held).hasSize(before.size() + 11 + held.size());
      assertThat(unnamed(io, read)).isEmpty();
    }

    /**
     * A catalog on the shared pool of daemon threads deletes off the operation's thread, once the
     * outcome is known; {@code awaitCleanup} waits for it.
     */
    @Test
    void theSharedPoolDeletesOffTheOperationsThread() throws Exception {
      Set<Thread> deleters = ConcurrentHashMap.newKeySet();
      RacingMetadataWrites io = new RacingMetadataWrites() {
        @Override
        public void deleteFile(String location) {
          deleters.add(Thread.currentThread());
          super.deleteFile(location);
        }
      };
      Map<String, String> properties = Map.of(
          CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE,
          LogCatalogProperties.RACE_MIN_WAIT_MS, "0",
          "fileio.catalog.inline", "true",
          "fileio.catalog.inline.manifests", "true",
          FileIOCatalog.INLINE_MAX_UPDATE_SIZE, "2048");
      try (FileIOCatalog winner = new FileIOCatalog("c", CATALOG, io, new HashMap<>());
          FileIOCatalog loser = new FileIOCatalog("c", CATALOG, io, new HashMap<>())) {
        winner.initialize("c", properties);
        loser.initialize("c", properties);
        tenAppends(winner);
        Table first = winner.loadTable(mixed);
        io.racer = () -> first.updateProperties().set("a", bigValue(4096)).commit();

        loser.loadTable(mixed).updateProperties().set("b", bigValue(4096)).commit();

        assertThat(io.racer).as("raced").isNull();
        assertThat(loser.awaitCleanup(30_000)).isTrue();
        assertThat(deleters).isNotEmpty().doesNotContain(Thread.currentThread());
        assertThat(unnamed(io, loser.loadTable(mixed))).isEmpty();
      }
    }
  }

  /** Properties of a catalog whose creates bind names by the namespace's version. */
  private static final Map<String, String> BY_NAMESPACE =
      Map.of(LogCatalogProperties.CREATE_CONDITION, "namespace");

  /**
   * What {@code operation} throws, while {@code change} lands before each of its appends to the
   * shared log of catalog "c" over {@code io} (and nothing if it returns).
   */
  private static Throwable raced(InMemoryAtomicFileIO io, Runnable change, Runnable operation) {
    InMemorySharedLog shared = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
    boolean[] inHook = {false};
    shared.intercept(new InMemorySharedLog.Interceptor() {
      @Override
      public InMemorySharedLog.WriteFault beforeWrite(
          InMemorySharedLog.Request request, byte[] payload) {
        if (request == InMemorySharedLog.Request.APPEND && !inHook[0]) {
          nested(inHook, change);
        }
        return InMemorySharedLog.WriteFault.NONE;
      }
    });
    try {
      operation.run();
      return null;
    } catch (RuntimeException e) {
      return e;
    } finally {
      shared.intercept(null);
    }
  }

  /**
   * Eight writers, catalogs "w0" to "w7" over {@code io} with {@code properties} each, on one
   * shared log (at catalog "c"'s location) whose appends wait 50 ms before they are sent, outside
   * the log's lock, so that every writer of a round reads before any of its appends lands: each
   * creates table "t" and its number in {@code ns} from a thread a latch releases. Each table's
   * outcome: {@link Created}, or what its create threw.
   */
  private static Map<TableIdentifier, Throwable> eightCreates(InMemoryAtomicFileIO io,
      Namespace ns, java.util.function.IntFunction<Map<String, String>> properties)
      throws InterruptedException {
    InMemorySharedLog shared = LocalCatalogMode.sharedLog(io, WAREHOUSE + "/catalog-c");
    List<LogCatalog> catalogs = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      catalogs.add(slowAppends(io, shared, "w" + i, properties.apply(i)));
    }
    catalogs.get(0).createNamespace(ns);
    java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
    Map<TableIdentifier, Throwable> outcomes = new ConcurrentHashMap<>();
    List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      LogCatalog catalog = catalogs.get(i);
      TableIdentifier table = TableIdentifier.of(ns, "t" + i);
      Thread thread = new Thread(() -> {
        try {
          start.await();
          catalog.createTable(table, SCHEMA);
          outcomes.put(table, new Created());
        } catch (Throwable e) {
          outcomes.put(table, e);
        }
      });
      thread.start();
      threads.add(thread);
    }
    start.countDown();
    for (Thread thread : threads) {
      thread.join(120_000);
    }
    assertThat(outcomes).hasSize(8);
    return outcomes;
  }

  /** A catalog that reads catalog "c" over {@code io}, on its shared log. */
  private static LogCatalog memlogReader(InMemoryAtomicFileIO io) {
    return LocalCatalogMode.MEMLOG.catalog(io, WAREHOUSE, "c", Map.of());
  }

  /** Runs {@code change}, another writer's, inside a hook of the log, flagged by {@code inHook}. */
  private static void nested(boolean[] inHook, Runnable change) {
    inHook[0] = true;
    try {
      change.run();
    } finally {
      inHook[0] = false;
    }
  }

  /**
   * A catalog {@code name} over {@code io}, on {@code shared}, whose appends wait 50 ms before
   * they are sent, with {@code extra} properties.
   */
  private static LogCatalog slowAppends(
      InMemoryAtomicFileIO io, InMemorySharedLog shared, String name, Map<String, String> extra) {
    Map<String, String> properties = new HashMap<>(extra);
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE);
    properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
    properties.put(LogCatalogProperties.RACE_MIN_WAIT_MS, "0");
    LogCatalog catalog = new LogCatalog(name, new SlowAppends(shared, 50), io, new HashMap<>());
    catalog.initialize(name, properties);
    return catalog;
  }

  /** The outcome of a create that returned. */
  private static final class Created extends Throwable {
    Created() {
      super(null, null, false, false);
    }
  }

  /** A shared log whose appends wait {@code delayMs} before they are sent, outside its lock. */
  private static final class SlowAppends implements org.intentlog.SharedLog {
    private final InMemorySharedLog log;
    private final long delayMs;

    SlowAppends(InMemorySharedLog log, long delayMs) {
      this.log = log;
      this.delayMs = delayMs;
    }

    @Override
    public org.intentlog.Capabilities capabilities() {
      return log.capabilities();
    }

    @Override
    public org.intentlog.LogView read() {
      return log.read();
    }

    @Override
    public org.intentlog.LogView readThrough(
        org.intentlog.Receipt receipt, java.time.Duration wait) {
      return log.readThrough(receipt, wait);
    }

    @Override
    public org.intentlog.LogTail probe() {
      return log.probe();
    }

    @Override
    public org.intentlog.Receipt append(byte[] record, org.intentlog.LogTail expected) {
      try {
        Thread.sleep(delayMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      return log.append(record, expected);
    }

    @Override
    public void putCheckpoint(org.intentlog.LogTail through, byte[] checkpoint) {
      log.putCheckpoint(through, checkpoint);
    }

    @Override
    public void trim(org.intentlog.LogTail through) {
      log.trim(through);
    }

    @Override
    public org.intentlog.LogView readAfter(org.intentlog.LogTail since) {
      return log.readAfter(since);
    }

    @Override
    public org.intentlog.PageStore pages() {
      return log.pages();
    }
  }

  /**
   * Runs {@code race}, another writer's, once, just before the next write to catalog "c"'s log:
   * its object, its shared log, or its segments on Append Blobs.
   */
  private static void beforeTheNextWrite(
      InMemoryAtomicFileIO io, LocalCatalogMode mode, Runnable race) {
    boolean[] ran = {false};
    Runnable once = () -> {
      if (!ran[0]) {
        ran[0] = true;
        race.run();
      }
    };
    if (mode.sharedLog) {
      LocalCatalogMode.sharedLog(io, CATALOG).intercept(new InMemorySharedLog.Interceptor() {
        @Override
        public InMemorySharedLog.WriteFault beforeWrite(
            InMemorySharedLog.Request request, byte[] payload) {
          if (request == InMemorySharedLog.Request.APPEND) {
            once.run();
          }
          return InMemorySharedLog.WriteFault.NONE;
        }
      });
    } else if (mode.azureLog) {
      LocalCatalogMode.azureStore(io, CATALOG).intercept((op, name) -> {
        if (op == org.intentlog.azure.InMemoryAppendBlobStore.Op.APPEND) {
          once.run();
        }
        return org.intentlog.azure.InMemoryAppendBlobStore.Fault.NONE;
      });
    } else {
      io.injectFaults((location, strategy) -> {
        if (location.equals(CATALOG)) {
          once.run();
        }
        return Fault.NONE;
      });
    }
  }

  private static void noHooks(InMemoryAtomicFileIO io, LocalCatalogMode mode) {
    io.injectFaults((location, strategy) -> Fault.NONE);
    if (mode.sharedLog) {
      LocalCatalogMode.sharedLog(io, CATALOG).intercept(null);
    }
    if (mode.azureLog) {
      LocalCatalogMode.azureStore(io, CATALOG).intercept(null);
    }
  }

  /**
   * Bug 124 (rename into freed name fails): a catalog transaction that dropped a table, or renamed
   * it out of its name, and renamed another into that name never committed: the commit refused the
   * name its own transaction freed (AlreadyExistsException), and a record that sent the rename by
   * name would have been rejected, since every action verifies on the state before the record,
   * where the name is taken. Such a rename now binds by the namespace's version, and the record
   * applies the drop or the rename out first. Found by TestCatalogFaultProperties' rejection
   * oracle (calibration set history, p16).
   */
  @Nested
  class ARenameIntoANameItsTransactionFrees {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");
    private final TableIdentifier u = TableIdentifier.of(ns, "u");
    private final TableIdentifier v = TableIdentifier.of(ns, "v");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    private LogCatalog setUp(LocalCatalogMode mode) {
      LogCatalog catalog = catalog(io, mode);
      catalog.createNamespace(ns);
      catalog.createTable(t, SCHEMA).newFastAppend().appendFile(dataFile("t1")).commit();
      catalog.createTable(u, SCHEMA).newFastAppend().appendFile(dataFile("u1")).commit();
      return catalog;
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "APPEND_TM", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void dropsATableAndRenamesAnotherToItsName(LocalCatalogMode mode) {
      CatalogTransaction txn =
          setUp(mode).createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      txn.asCatalog().renameTable(t, u);
      txn.commitTransaction();

      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listTables(ns)).containsExactly(u);
      assertThat(dataFiles(reader.loadTable(u))).containsExactly("mem:///data/t1.parquet");
      mode.assertCommitPolicy(io);
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "APPEND_TM", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void renamesOneOutOfANameAndAnotherIntoIt(LocalCatalogMode mode) {
      CatalogTransaction txn =
          setUp(mode).createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(u, v);
      txn.asCatalog().renameTable(t, u);
      txn.commitTransaction();

      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(u, v);
      assertThat(dataFiles(reader.loadTable(u))).containsExactly("mem:///data/t1.parquet");
      assertThat(dataFiles(reader.loadTable(v))).containsExactly("mem:///data/u1.parquet");
      mode.assertCommitPolicy(io);
    }

    /**
     * A create elsewhere in the namespace as it commits moves the version it binds by, which
     * rejects its record; a rename and a drop, writes that read nothing, take the namespace as it
     * commits: staged again on the read it was rejected on, it lands there (Bug 177's second
     * case).
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void landsStagedAgainWhenTheNamespaceChangesAsItCommits(LocalCatalogMode mode) {
      LogCatalog catalog = setUp(mode);
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      txn.asCatalog().renameTable(t, u);
      beforeTheNextWrite(io, mode, () -> catalog(io, mode).createTable(v, SCHEMA));

      txn.commitTransaction();
      noHooks(io, mode);

      assertThat(catalog.log().counts().conflictReasons()).containsOnlyKeys("namespace: version");
      assertThat(catalog.log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(u, v);
      assertThat(dataFiles(reader.loadTable(u))).containsExactly("mem:///data/t1.parquet");
    }

    /** Another table that took the name as it commits is a name that exists. */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "COMPACT_ML", "MEMLOG", "AZLOG_TM"})
    void failsAsExistingWhenAnotherTableTakesTheName(LocalCatalogMode mode) {
      CatalogTransaction txn =
          setUp(mode).createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      txn.asCatalog().renameTable(t, u);
      beforeTheNextWrite(io, mode, () -> {
        LogCatalog other = catalog(io, mode);
        other.dropTable(u, false);
        other.createTable(u, SCHEMA);
      });

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(AlreadyExistsException.class);
      noHooks(io, mode);
      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(t, u);
      assertThat(dataFiles(reader.loadTable(u))).isEmpty();
    }
  }

  /**
   * Bug 126 (second drop missed renamed table): a CatalogMutation that dropped a table, renamed
   * another into its name (Bug 124) and dropped that name again left the renamed table there: the
   * second drop resolved the name against the read, whose table there the transaction had dropped
   * already, and staged that drop again. A record drops tables by their names in the read and
   * renames after them, so it cannot drop a table in a rename's place without losing the
   * conditions the rename binds its name by, which it must meet where it lands: such a drop is
   * refused, as is a second drop of a table. Found by the multi-writer fuzzer (round views-r0),
   * which drives CatalogMutation directly; the catalog-transaction API drops a renamed table by its
   * name in the read, with no rename.
   */
  @Nested
  class ADropOfANameARenameTook {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");
    private final TableIdentifier u = TableIdentifier.of(ns, "u");
    private final TableIdentifier v = TableIdentifier.of(ns, "v");
    private final CatalogLog log = log(new CasFileIO(), APPEND);

    private Replica<CatalogState> setUp() {
      new CatalogMutation(log.empty())
          .createNamespace(ns)
          .createTable(t, "mem:///ns/t/v1.metadata.json")
          .createTable(u, "mem:///ns/u/v1.metadata.json")
          .commit(log);
      return log.read();
    }

    @Test
    void refusesToDropTheTableRenamedIntoANameItFreed() {
      CatalogMutation mut = new CatalogMutation(setUp()).dropTable(u).renameTable(t, u);
      assertThatThrownBy(() -> mut.dropTable(u)).isInstanceOf(IllegalArgumentException.class);

      mut.commit(log); // as staged before the refused drop
      CatalogState after = log.read().state();
      assertThat(after.tables()).containsExactly(u);
      assertThat(after.location(u)).isEqualTo("mem:///ns/t/v1.metadata.json");
    }

    @Test
    void refusesToDropTheTableRenamedIntoANewName() {
      CatalogMutation mut = new CatalogMutation(setUp()).renameTable(t, v);
      assertThatThrownBy(() -> mut.dropTable(v)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesToDropATableTwice() {
      CatalogMutation mut = new CatalogMutation(setUp()).dropTable(u);
      assertThatThrownBy(() -> mut.dropTable(u)).isInstanceOf(NoSuchTableException.class);
    }
  }

  /**
   * Bug 129 (sealed rejections misattributed): a record that needs a snapshot sealed since its
   * writer read the table (its parent, or one on its branch back to it) is rejected, and Iceberg
   * retries it, but its reason was the conflict encoding's: a merge that finds its parent's
   * summary gone, or a window whose parent "is not an ancestor of its branch's head", which the
   * conflict counts (and catalog-bench's conflict reasons) then took for conflicts. The rebase
   * oracle's paged twin found it (gap plan 2.9): its unpaged subject merged these records, or
   * rejected them for another reason. A table update now explains a rejection by the sealed
   * snapshot it needed first ({@code sealed: ...}), and its import blocks last, as before.
   */
  @Nested
  class SealedRejectionsSaySealed {
    @Test
    void aMergeWhoseParentWasSealed() {
      TestRebaseProperties.verify(BlindAppendEncoding.NAME, 2, true, LocalCatalogMode.APPEND_ML,
          true, false, List.of(),
          List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)),
          List.of(cmd(TableScript.Kind.FAST_APPEND, 4, 0, 9),
              cmd(TableScript.Kind.FAST_APPEND, 5, 8, 0)),
          cmd(TableScript.Kind.BRANCH_APPEND, 2, 10, 2), new int[] {1, 1});
    }

    @Test
    void aWindowThatReachesASealedSnapshot() {
      TestRebaseProperties.verify(ManifestWindowEncoding.NAME, 2, true, LocalCatalogMode.CAS_ML,
          true, true, List.of(),
          List.of(cmd(TableScript.Kind.MERGE_APPEND, 11, 1, 9),
              cmd(TableScript.Kind.MERGE_APPEND, 1, 1, 5),
              cmd(TableScript.Kind.FAST_APPEND, 2, 1, 9)),
          List.of(cmd(TableScript.Kind.FAST_APPEND, 4, 1, 0),
              cmd(TableScript.Kind.EQUALITY_DELETE, 8, 1, 0),
              cmd(TableScript.Kind.DELETE_PARTITION, 6, 1, 1)),
          cmd(TableScript.Kind.DELETE_PARTITION, 3, 1, 1), new int[] {1, 0});
    }

    /**
     * Only the sealed snapshots come first: a full update whose import blocks the table where it
     * lands cannot take (a writer re-inlining a table the window changed) still says what its
     * encoding says, as an unpaged catalog does.
     */
    @Test
    void anImportItsTableCannotTakeKeepsTheEncodingsReason() {
      TestRebaseProperties.verify(AdmitDeltasEncoding.register(), 2, true,
          LocalCatalogMode.APPEND_ML, true, false, List.of(),
          List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
              cmd(TableScript.Kind.UPGRADE, 0, 0, 0),
              cmd(TableScript.Kind.POSITION_DELETE, 10, 7, 1),
              cmd(TableScript.Kind.CATALOG_TXN, 10, 3, 7)),
          List.of(cmd(TableScript.Kind.MERGE_APPEND, 4, 0, 7)),
          cmd(TableScript.Kind.MERGE_APPEND, 11, 11, 0), new int[] {1, 0});
    }
  }

  /**
   * Bug 130 (bring-back restates pooled manifest): a v3 table's lists give row ids to the data
   * manifests written before its upgrade (a first-row-id), which the lists from before it lack;
   * the inline lists share one pool entry per path, so a list that restates one goes to a file.
   * A snapshot from before the upgrade with an inline list, sealed since (by commits of a writer
   * whose lists are files), leaves the pool, and a later inline list pools the manifest with row
   * ids. A tag on the sealed snapshot brought its list back with the manifest's old entry, which
   * replay pooled in place of the newer one: the current snapshot's list then read the manifest
   * without its row ids (and the replay check failed: p19-r0 faultA2.2, a TAG_OLD). Its writer
   * now writes a metadata file, as for any list that restates the pool, and replay refuses a
   * record that brings one back ({@code sealed: ...}).
   */
  @Nested
  class ABroughtBackListThatRestatesThePool {
    @Test
    void aTagOnASnapshotFromBeforeAnUpgrade() throws Exception {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> paging = Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "2", LogCatalogProperties.SNAPSHOT_WINDOW, "1");
      LogCatalog lists = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging);
      lists.createNamespace(Namespace.of("ns"));
      TableIdentifier id = TableIdentifier.of("ns", "t");
      Table table = lists.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2")
          .create();
      table.newFastAppend().appendFile(dataFile("u0")).commit();
      long beforeUpgrade = table.currentSnapshot().snapshotId();
      table.updateProperties().set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").commit();
      // A writer whose lists are files commits until the snapshot from before the upgrade seals
      LogCatalog files = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", paging);
      Table filed = files.loadTable(id);
      filed.newFastAppend().appendFile(dataFile("u1")).commit();
      filed.newFastAppend().appendFile(dataFile("u2")).commit();
      CatalogState state = lists.log().read().state();
      int tblId = state.tableId(id);
      assertThat(state.isInlineTable(id)).isTrue();
      assertThat(state.sealedBlockOf(tblId, beforeUpgrade)).isNotNull();
      // An inline list after the upgrade pools the old manifest with its row ids
      Table inline = lists.loadTable(id);
      inline.newFastAppend().appendFile(dataFile("u3")).commit();
      Map<String, Long> current = firstRowIds(inline.currentSnapshot(), io);
      Map<String, Long> old = firstRowIds(inline.snapshot(beforeUpgrade), io);
      assertThat(current).isNotEqualTo(old);

      lists.loadTable(id).manageSnapshots().createTag("t", beforeUpgrade).commit();

      Table read = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging).loadTable(id);
      assertThat(read.refs().get("t").snapshotId()).isEqualTo(beforeUpgrade);
      assertThat(firstRowIds(read.currentSnapshot(), io)).isEqualTo(current);
      assertThat(firstRowIds(read.snapshot(beforeUpgrade), io)).isEqualTo(old);
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /**
     * A writer whose commit read the table before the newer entry was pooled (an inline list's
     * append lands just before its write) finds no restatement and sends the snapshot back:
     * replay refuses the record as needing a sealed snapshot, and the tag fails as a conflict
     * (Iceberg commits a ref change once). A tag on a fresh read writes a metadata file.
     */
    @Test
    void aTagThatAnInlineListOvertakesIsRefusedThenWrittenToAFile() throws Exception {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> paging = Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "2", LogCatalogProperties.SNAPSHOT_WINDOW, "1");
      LogCatalog lists = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging);
      lists.createNamespace(Namespace.of("ns"));
      TableIdentifier id = TableIdentifier.of("ns", "t");
      Table table = lists.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2")
          .create();
      table.newFastAppend().appendFile(dataFile("u0")).commit();
      long beforeUpgrade = table.currentSnapshot().snapshotId();
      table.updateProperties().set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").commit();
      LogCatalog files = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", paging);
      Table filed = files.loadTable(id);
      filed.newFastAppend().appendFile(dataFile("u1")).commit();
      filed.newFastAppend().appendFile(dataFile("u2")).commit();
      Map<String, Long> old = firstRowIds(table.snapshot(beforeUpgrade), io);

      // The tagging writer's commit reads the table; an inline list's append lands just before
      // its first write
      LogCatalog stale = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging);
      Table tagging = stale.loadTable(id);
      boolean[] raced = {false};
      List<Map<String, Long>> current = new ArrayList<>();
      io.injectFaults((location, strategy) -> {
        if (!raced[0] && location.equals(WAREHOUSE + "/catalog-c")) {
          raced[0] = true;
          Table inline = lists.loadTable(id);
          inline.newFastAppend().appendFile(dataFile("u3")).commit();
          current.add(firstRowIds(inline.currentSnapshot(), io));
        }
        return InMemoryAtomicFileIO.Fault.NONE;
      });
      try {
        assertThatThrownBy(() -> tagging.manageSnapshots().createTag("t", beforeUpgrade).commit())
            .isInstanceOf(org.apache.iceberg.exceptions.CommitFailedException.class);
      } finally {
        io.injectFaults((location, strategy) -> InMemoryAtomicFileIO.Fault.NONE);
      }
      assertThat(raced[0]).isTrue();
      assertThat(current.get(0)).isNotEqualTo(old);

      assertThat(stale.log().counts().conflictReasons().keySet())
          .anyMatch(reason -> reason.startsWith("sealed: snapshot " + beforeUpgrade
              + " restates pooled manifest"));
      stale.loadTable(id).manageSnapshots().createTag("t", beforeUpgrade).commit();
      Table read = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging).loadTable(id);
      assertThat(read.refs().get("t").snapshotId()).isEqualTo(beforeUpgrade);
      assertThat(firstRowIds(read.currentSnapshot(), io)).isEqualTo(current.get(0));
      assertThat(firstRowIds(read.snapshot(beforeUpgrade), io)).isEqualTo(old);
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /** Each data manifest of {@code snapshot}'s list, by path, with its first row id. */
    private Map<String, Long> firstRowIds(org.apache.iceberg.Snapshot snapshot, FileIO io) {
      Map<String, Long> ids = new java.util.TreeMap<>();
      for (ManifestFile manifest : snapshot.dataManifests(io)) {
        ids.put(manifest.path(), manifest.firstRowId());
      }
      return ids;
    }
  }

  /**
   * Bug 182 (brought-back list drops row ids): a commit that moves main back onto a sealed snapshot
   * from before the table's upgrade to v3 and appends there brings that snapshot back, and builds
   * the new snapshot's list on the list the leaf carries, by path. The new snapshot keeps the old
   * snapshot's manifest, to which its v3 list gives row ids (a first-row-id), but the leaf names it
   * without them. Replay pools the leaf's entry and builds the new list on it, so the table's
   * current snapshot read the manifest without row ids. The writer checked its lists against the
   * pool, which no longer held the manifest (its snapshot sealed), and not against the lists it
   * brought back. An unpaged table's writer, whose pool holds the old entry, writes a metadata
   * file. Found by the rebase oracle's paged twin, round p60-r0's rebase.7.
   */
  @Nested
  class ARowIdOfAManifestOfABroughtBackList {
    @Test
    void anAppendOnASnapshotFromBeforeAnUpgradeMainWasRolledBackTo() throws Exception {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> paging = Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "0");
      LogCatalog catalog = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging);
      catalog.createNamespace(Namespace.of("ns"));
      TableIdentifier id = TableIdentifier.of("ns", "t");
      Table table = catalog.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2")
          .create();
      table.newFastAppend().appendFile(dataFile("r0")).commit();
      long beforeUpgrade = table.currentSnapshot().snapshotId();
      table.updateProperties().set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").commit();
      // A rewrite's list names none of the old snapshot's manifests, which seals
      table.newRewrite()
          .deleteFile(dataFile("r0"))
          .addFile(dataFile("r1"))
          .commit();
      CatalogState state = catalog.log().read().state();
      int tblId = state.tableId(id);
      assertThat(state.sealedBlockOf(tblId, beforeUpgrade)).isNotNull();
      List<String> old = table.snapshot(beforeUpgrade).dataManifests(io).stream()
          .map(ManifestFile::path).toList();
      assertThat(state.manifestPool(tblId).keySet()).doesNotContainAnyElementsOf(old);

      org.apache.iceberg.Transaction txn = table.newTransaction();
      txn.manageSnapshots().rollbackTo(beforeUpgrade).commit();
      txn.newFastAppend().appendFile(dataFile("r2")).commit();
      Map<String, Long> committed = firstRowIds(txn.table().currentSnapshot(), io);
      assertThat(committed.keySet()).containsAll(old);
      assertThat(committed.values()).doesNotContainNull();
      txn.commitTransaction();

      Table read = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging).loadTable(id);
      assertThat(read.currentSnapshot().parentId()).isEqualTo(beforeUpgrade);
      assertThat(firstRowIds(read.currentSnapshot(), io)).isEqualTo(committed);
      assertThat(firstRowIds(read.snapshot(beforeUpgrade), io).values()).containsOnlyNulls();
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    @Test
    void aStagedAppendOnARollbackInACatalogTransaction() {
      // round p60-r0, rebase.7 (seed 7450575000154253488, try 33)
      TestRebaseProperties.verifyStep(LamportMinusPropertiesEncoding.NAME, 2, true,
          LocalCatalogMode.APPEND_ML, false, true, List.of(),
          List.of(cmd(TableScript.Kind.REPLACE_PARTITIONS, 10, 9, 9),
              cmd(TableScript.Kind.UPGRADE, 2, 2, 10),
              cmd(TableScript.Kind.REWRITE_FILES, 10, 9, 8),
              cmd(TableScript.Kind.UPGRADE, 1, 3, 10),
              cmd(TableScript.Kind.BRANCH_APPEND, 6, 9, 9),
              cmd(TableScript.Kind.CATALOG_TXN, 2, 2, 2),
              cmd(TableScript.Kind.ROLLBACK, 6, 3, 9),
              cmd(TableScript.Kind.UPGRADE, 2, 0, 9),
              cmd(TableScript.Kind.STAGED_APPEND, 9, 8, 10)),
          List.of(cmd(TableScript.Kind.CREATE_TAG, 11, 6, 0),
              cmd(TableScript.Kind.MERGE_APPEND, 4, 1, 11)),
          List.of(cmd(TableScript.Kind.BRANCH_APPEND, 5, 4, 0)), new int[] {1, 0});
    }

    /** Each data manifest of {@code snapshot}'s list, by path, with its first row id. */
    private Map<String, Long> firstRowIds(org.apache.iceberg.Snapshot snapshot, FileIO io) {
      Map<String, Long> ids = new java.util.TreeMap<>();
      for (ManifestFile manifest : snapshot.dataManifests(io)) {
        ids.put(manifest.path(), manifest.firstRowId());
      }
      return ids;
    }
  }

  /**
   * Bug 183 (brought-back lists restate each other): two sealed snapshots of a table upgraded to v3
   * can name one manifest with two entries, one from before the upgrade without row ids and one
   * after it with them (Bug 130's case: the later list pooled the manifest once the earlier had
   * sealed, then sealed itself), each in its own page. A record that brings both back (two tags in
   * one transaction) pooled one entry and then restated it with the other: the replay check fails,
   * and without it one of the lists read the other's entry. The writer compared each brought-back
   * list with the pool alone, which held neither. It now compares them with each other too, and
   * writes a metadata file, which holds each list as it is.
   */
  @Nested
  class TwoBroughtBackListsOfOneManifest {
    @Test
    void tagsOnSnapshotsFromBeforeAndAfterAnUpgradeInOneTransaction() throws Exception {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> paging = Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "0");
      LogCatalog lists = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging);
      lists.createNamespace(Namespace.of("ns"));
      TableIdentifier id = TableIdentifier.of("ns", "t");
      Table table = lists.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2")
          .create();
      table.newFastAppend().appendFile(dataFile("l0")).commit();
      long beforeUpgrade = table.currentSnapshot().snapshotId();
      table.updateProperties().set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").commit();
      // A writer whose lists are files commits, so the snapshot from before the upgrade seals and
      // its manifest leaves the pool; an inline list after it pools the manifest with row ids
      LogCatalog files = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", paging);
      files.loadTable(id).newFastAppend().appendFile(dataFile("l1")).commit();
      Table inline = lists.loadTable(id);
      inline.newFastAppend().appendFile(dataFile("l2")).commit();
      long afterUpgrade = inline.currentSnapshot().snapshotId();
      // ... and its snapshot seals too, once no inline list names the manifest
      inline.newRewrite().deleteFile(dataFile("l0")).addFile(dataFile("l3")).commit();
      inline.newFastAppend().appendFile(dataFile("l4")).commit();
      CatalogState state = lists.log().read().state();
      int tblId = state.tableId(id);
      assertThat(state.isInlineTable(id)).isTrue();
      assertThat(state.sealedBlockOf(tblId, beforeUpgrade)).isNotNull();
      assertThat(state.sealedBlockOf(tblId, afterUpgrade)).isNotNull();
      Map<String, Long> before = firstRowIds(inline.snapshot(beforeUpgrade), io);
      Map<String, Long> after = firstRowIds(inline.snapshot(afterUpgrade), io);
      String shared = before.keySet().iterator().next();
      assertThat(before.get(shared)).isNull();
      assertThat(after.get(shared)).isNotNull();
      assertThat(state.manifestPool(tblId)).doesNotContainKey(shared);

      org.apache.iceberg.Transaction txn = lists.loadTable(id).newTransaction();
      txn.manageSnapshots().createTag("before", beforeUpgrade).commit();
      txn.manageSnapshots().createTag("after", afterUpgrade).commit();
      txn.commitTransaction();

      Table read = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging).loadTable(id);
      assertThat(read.refs().get("before").snapshotId()).isEqualTo(beforeUpgrade);
      assertThat(read.refs().get("after").snapshotId()).isEqualTo(afterUpgrade);
      assertThat(firstRowIds(read.snapshot(beforeUpgrade), io)).isEqualTo(before);
      assertThat(firstRowIds(read.snapshot(afterUpgrade), io)).isEqualTo(after);
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /** Each data manifest of {@code snapshot}'s list, by path, with its first row id. */
    private Map<String, Long> firstRowIds(org.apache.iceberg.Snapshot snapshot, FileIO io) {
      Map<String, Long> ids = new java.util.TreeMap<>();
      for (ManifestFile manifest : snapshot.dataManifests(io)) {
        ids.put(manifest.path(), manifest.firstRowId());
      }
      return ids;
    }
  }

  /**
   * Bug 184 (replay kept restated brought-back entry): the lists a record brings back join the
   * table's pool before the lists it sends, and a pooled path's entry never changes. Replay judged
   * each brought-back list, and each manifest the record adds, against the pool as it stood before
   * the record, not against the other lists the record brings back. A record naming one manifest
   * with two entries across the lists it brings back (two sealed snapshots, from before and after
   * the table's upgrade to v3), or in a list it sends and one it brings back, passed: the replay
   * check failed at its apply, and without it the pool kept one entry, which the other snapshot's
   * list then read. Writers send neither (Bugs 182 and 183: they write a metadata file), so these
   * records are made by hand. Neither applies, as a list that restates the pool does not.
   */
  @Nested
  class ARecordThatRestatesAListItBringsBack {
    private static final long NEW = 33L;
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final TableIdentifier id = TableIdentifier.of("ns", "t");
    private long beforeUpgrade; // sealed: its list names the shared manifest without row ids
    private long afterUpgrade; // sealed: its list names it with them
    private String shared;
    private CatalogLog log;
    private Replica<CatalogState> read;
    private org.apache.iceberg.TableMetadata base;
    private int tblId;
    private String prefix;

    @Test
    void twoListsItBringsBackNameOneManifestWithTwoEntries() {
      twoSealedListsOfOneManifest();
      SnapshotPages.BroughtBack before = bringBack(beforeUpgrade);
      SnapshotPages.BroughtBack after = bringBack(afterUpgrade);
      assertThat(entryOf(before).firstRowId()).isNull();
      assertThat(entryOf(after).firstRowId()).isNotNull();

      assertThatThrownBy(() -> commit(
              List.of(tag("before", beforeUpgrade), tag("after", afterUpgrade)), before, after))
          .isInstanceOf(CommitFailedException.class);

      String reason = "sealed: snapshot " + afterUpgrade + " restates manifest " + shared
          + " of snapshot " + beforeUpgrade;
      assertThat(log.counts().conflictReasons()).containsExactly(Map.entry(reason, 1L));
      assertThat(rejectedInTheLog()).containsExactly(Map.entry(reason, 1L));
      assertUnchanged();
    }

    /** Brought back one record at a time, the second list restates the pool (Bug 130). */
    @Test
    void theSameListsBroughtBackInTwoRecordsRestateThePool() {
      twoSealedListsOfOneManifest();
      commit(List.of(tag("before", beforeUpgrade)), bringBack(beforeUpgrade));
      reread();
      assertThat(read.state().manifestPool(tblId).get(shared).firstRowId()).isNull();

      assertThatThrownBy(
              () -> commit(List.of(tag("after", afterUpgrade)), bringBack(afterUpgrade)))
          .isInstanceOf(CommitFailedException.class);

      String reason =
          "sealed: snapshot " + afterUpgrade + " restates pooled manifest " + shared;
      assertThat(log.counts().conflictReasons()).containsExactly(Map.entry(reason, 1L));
      assertThat(rejectedInTheLog()).containsExactly(Map.entry(reason, 1L));
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    @Test
    void aListItSendsRestatesTheEntryOfAListItBringsBack() {
      twoSealedListsOfOneManifest();
      SnapshotPages.BroughtBack before = bringBack(beforeUpgrade);
      // a new snapshot on main whose list gives the manifest the row ids the later list gave it
      ManifestFile withRowIds = entryOf(bringBack(afterUpgrade));

      assertThatThrownBy(
              () -> commit(appendNaming(withRowIds, tag("before", beforeUpgrade)), before))
          .isInstanceOf(CommitFailedException.class);

      assertThat(log.counts().conflictReasons())
          .containsExactly(Map.entry(ProtoCodec.POOL_RESTATED, 1L));
      assertThat(rejectedInTheLog()).containsExactly(Map.entry(ProtoCodec.POOL_RESTATED, 1L));
      assertUnchanged();
    }

    /** The same record, its list naming the manifest with the brought-back list's entry. */
    @Test
    void aListItSendsWithTheEntryOfAListItBringsBackApplies() {
      twoSealedListsOfOneManifest();
      SnapshotPages.BroughtBack before = bringBack(beforeUpgrade);

      Replica<CatalogState> landed =
          commit(appendNaming(entryOf(before), tag("before", beforeUpgrade)), before);

      CatalogState state = landed.state();
      assertThat(state.snapshotManifests(tblId).get(NEW)).first().isEqualTo(shared);
      assertThat(state.snapshotManifests(tblId).get(beforeUpgrade)).containsExactly(shared);
      assertThat(state.manifestPool(tblId).get(shared).firstRowId()).isNull();
      assertThat(rejectedInTheLog()).isEmpty();
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /**
     * Bug 183's table: two sealed snapshots whose lists name one manifest with two entries, the
     * first without row ids and the second with them, and a pool that holds neither.
     */
    private void twoSealedListsOfOneManifest() {
      Map<String, String> paging = Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "0");
      LogCatalog lists = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", paging);
      lists.createNamespace(Namespace.of("ns"));
      Table table = lists.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2")
          .create();
      table.newFastAppend().appendFile(dataFile("k0")).commit();
      beforeUpgrade = table.currentSnapshot().snapshotId();
      table.updateProperties().set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").commit();
      LogCatalog files = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", paging);
      files.loadTable(id).newFastAppend().appendFile(dataFile("k1")).commit();
      Table inline = lists.loadTable(id);
      inline.newFastAppend().appendFile(dataFile("k2")).commit();
      afterUpgrade = inline.currentSnapshot().snapshotId();
      inline.newRewrite().deleteFile(dataFile("k0")).addFile(dataFile("k3")).commit();
      inline.newFastAppend().appendFile(dataFile("k4")).commit();

      log = CatalogTestSupport.log(io, CATALOG);
      reread();
      CatalogState state = read.state();
      tblId = state.tableId(id);
      prefix = state.allManifestPrefixes().getOrDefault(tblId, "");
      assertThat(state.sealedBlockOf(tblId, beforeUpgrade)).isNotNull();
      assertThat(state.sealedBlockOf(tblId, afterUpgrade)).isNotNull();
      List<ManifestFile> old = SnapshotPages.decodeLeaf(bringBack(beforeUpgrade).leaf, prefix)
          .manifests;
      assertThat(old).hasSize(1);
      shared = old.get(0).path();
      assertThat(state.manifestPool(tblId)).doesNotContainKey(shared);
    }

    /** The catalog and the table as they are now. */
    private void reread() {
      read = log.read();
      base = ((org.apache.iceberg.HasTableOperations)
              LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id))
          .operations().current();
    }

    /** Sealed snapshot {@code snapshotId} with its proof, from its block's page. */
    private SnapshotPages.BroughtBack bringBack(long snapshotId) {
      SnapshotPages.SealedBlock block = read.state().sealedBlockOf(tblId, snapshotId);
      return SnapshotPages.bringBack(
          SnapshotPages.read(log.pages(), tblId, block, prefix), snapshotId, prefix);
    }

    /** The shared manifest's entry in the list {@code back} brings back. */
    private ManifestFile entryOf(SnapshotPages.BroughtBack back) {
      return SnapshotPages.decodeLeaf(back.leaf, prefix).manifests.stream()
          .filter(manifest -> manifest.path().equals(shared))
          .findFirst()
          .orElseThrow();
    }

    private InlineDeltaCodec.SetSnapshotRefUpdate tag(String name, long snapshotId) {
      return new InlineDeltaCodec.SetSnapshotRefUpdate(name, snapshotId, "tag", 0, 0L, 0L);
    }

    /**
     * A new snapshot {@link #NEW}, main's head, on the current one, whose list is its parent's with
     * {@code entry} first, and {@code ref}.
     */
    private List<InlineDeltaCodec.DeltaUpdate> appendNaming(
        ManifestFile entry, InlineDeltaCodec.SetSnapshotRefUpdate ref) {
      return List.of(
          new InlineDeltaCodec.AddSnapshotUpdate(
              NEW, "", Map.of("operation", "append"), false, List.of(), 0L, null, 0L,
              base.currentSnapshot().snapshotId(), base.nextRowId(), null, null),
          new InlineDeltaCodec.SetSnapshotRefUpdate("main", NEW, "branch", 0, 0L, 0L),
          ref,
          new InlineDeltaCodec.AddManifestUpdate(NEW, entry, prefix, 0));
    }

    private Replica<CatalogState> commit(
        List<InlineDeltaCodec.DeltaUpdate> updates, SnapshotPages.BroughtBack... back) {
      byte[] delta = InlineDeltaCodec.encodeDelta(updates, base.lastUpdatedMillis() + 1, base);
      return new CatalogMutation(read)
          .updateTableInlineDelta(id, delta)
          .bringingBack(id, List.of(back))
          .commit(log);
    }

    /** The table as the setup left it: neither snapshot back, nor the manifest pooled. */
    private void assertUnchanged() {
      CatalogState state = CatalogTestSupport.log(io, CATALOG).read().state();
      assertThat(state.sealedBlockOf(tblId, beforeUpgrade)).isNotNull();
      assertThat(state.sealedBlockOf(tblId, afterUpgrade)).isNotNull();
      assertThat(state.manifestPool(tblId)).doesNotContainKey(shared);
      assertThat(state.snapshotManifests(tblId)).doesNotContainKey(NEW);
      Table table =
          LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id);
      assertThat(table.refs()).containsOnlyKeys("main");
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /** Why replay rejected each record in the catalog's object, counted by reason. */
    private Map<String, Long> rejectedInTheLog() {
      org.intentlog.LogView view;
      try (InputStream in = io.newInputFile(CATALOG).newStream()) {
        view = AtomicFileLog.decode(in.readAllBytes());
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      Map<String, Long> reasons = new java.util.TreeMap<>();
      Replay.replay(CatalogStateMachine.INSTANCE, view.checkpoint().orElse(null), view.records(),
          null, (record, reason) -> reasons.merge(reason, 1L, Long::sum));
      return reasons;
    }
  }

  /** How the pool loses a manifest, after a record that restated it was rejected. */
  enum PoolLoss {
    /** The snapshot whose list pooled it expires. */
    EXPIRY,
    /** It seals, an append to main moving the sealing line past it. */
    SEALED_BY_MAIN,
    /** It seals, an append to another branch moving the sealing line past it. */
    SEALED_BY_BRANCH
  }

  /** What of a record restates the pool. */
  enum PoolRestating {
    /** A list it brings back from a sealed block (SnapshotPages.restatedByLeaf). */
    A_LIST_IT_BRINGS_BACK,
    /** A manifest its new snapshot's list adds (restatesPooledManifest). */
    A_MANIFEST_IT_ADDS
  }

  /** Every encoding, every way the pool loses the manifest, and both restatements. */
  static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> poolRestatements() {
    List<org.junit.jupiter.params.provider.Arguments> cases = new ArrayList<>();
    for (String encoding : List.of(LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
        ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME)) {
      for (PoolLoss loss : PoolLoss.values()) {
        for (PoolRestating restating : PoolRestating.values()) {
          cases.add(org.junit.jupiter.params.provider.Arguments.of(encoding, loss, restating));
        }
      }
    }
    return cases.stream();
  }

  /**
   * Bug 185 (late copy passed pool check): a record replay rejects because a list it brings back,
   * or a list it sends, names a manifest with another entry than the table's pool holds must stay
   * rejected wherever a copy of it lands later (S2), the copy keeping its id: the committed set
   * holds only the ids of records that applied, so replay judges each copy of a rejected one again.
   * The pool holds a path only while an inline list names it, so a later state may hold none: the
   * snapshot whose list pooled it expired, or sealed. A merging encoding admits a delta on a
   * version past the one its writer read, where the pool had lost it, and the copy applied: every
   * merging encoding past an expiry or the commit to another branch that sealed the pooling list,
   * and all but concern-vector past one to main, on paged tables and, for a manifest the record's
   * list adds, past an expiry on unpaged ones. A merge now refuses a record that brings sealed
   * snapshots back, or whose list adds another snapshot's manifest that its parent's inline list
   * does not name, so these checks judge it only on its base (Landing). Writers send no such
   * record (they write a metadata file), so the records are made by hand: blind appends on main's
   * head, as Iceberg's fast append commits one. The control, a list that moves the manifests it
   * keeps, as its writer sends it, merges as before.
   */
  @Nested
  class ARecordRejectedForRestatingThePool {
    private static final long NEW = 33L;
    private static final String ANOTHER_SNAPSHOTS_MANIFEST =
        "merge: it adds another snapshot's manifest its parent's list does not name";
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final TableIdentifier id = TableIdentifier.of("ns", "t");
    private LogCatalog lists;
    private long beforeUpgrade; // sealed: its list names the shared manifest without row ids
    private long pooling; // inline: its list pools the shared manifest, with row ids
    private String shared;
    private String branch;
    private CatalogLog log;
    private Replica<CatalogState> read;
    private org.apache.iceberg.TableMetadata base;
    private int tblId;
    private String prefix;

    /**
     * On Bug 130's table, paged: the record brings back the sealed snapshot from before the
     * upgrade, which it does not need, or its list names the shared manifest with row ids other
     * than the pool's.
     */
    @ParameterizedTest(name = "{0}, {1}, {2}")
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#poolRestatements")
    void staysRejectedOnceThePoolLosesTheManifest(
        String encoding, PoolLoss loss, PoolRestating restating) {
      tableWhoseInlineListPoolsASealedListsManifest(encoding);
      SnapshotPages.BroughtBack back = bringBack(beforeUpgrade);
      ManifestFile pooled = read.state().manifestPool(tblId).get(shared);
      assertThat(entryOf(back).firstRowId()).isNull();
      assertThat(pooled.firstRowId()).isNotNull();
      byte[] record;
      String merge;
      if (restating == PoolRestating.A_LIST_IT_BRINGS_BACK) {
        record = rejected(append(null),
            "sealed: snapshot " + beforeUpgrade + " restates pooled manifest " + shared, back);
        merge = "merge: it brings back sealed snapshots";
      } else {
        record = rejected(append(withOtherRowIds(pooled)), ProtoCodec.POOL_RESTATED);
        merge = ANOTHER_SNAPSHOTS_MANIFEST;
      }

      losePooledManifest(loss);
      assertThat(CatalogTestSupport.log(io, CATALOG).read().state().sealedBlockOf(
          tblId, beforeUpgrade)).isNotNull();

      // Where the encoding admits the copy (an append on main's head, past an expiry or another
      // branch's commit; under all but concern-vector, past main's), only its merge refuses it
      landACopy(record, mergesPast(encoding, loss) ? merge : null);
      assertThat(CatalogTestSupport.log(io, CATALOG).read().state().sealedBlockOf(
          tblId, beforeUpgrade)).isNotNull();
    }

    /**
     * An unpaged table's pool loses a manifest too, once the snapshots whose lists name it expire:
     * a record whose list names it with another entry than the pool's, rejected while the pool
     * holds it, stays rejected after.
     */
    @ParameterizedTest
    @ValueSource(strings = {LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
        ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME})
    void aManifestItAddsStaysRejectedOnceItsSnapshotExpiresUnpaged(String encoding) {
      lists = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "0",
          LogCatalogProperties.CONFLICT_ENCODING, encoding));
      lists.createNamespace(Namespace.of("ns"));
      Table table = lists.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3")
          .create();
      table.newFastAppend().appendFile(dataFile("q0")).commit();
      pooling = table.currentSnapshot().snapshotId();
      table.newRewrite().deleteFile(dataFile("q0")).addFile(dataFile("q1")).commit();
      long head = table.currentSnapshot().snapshotId();
      log = CatalogTestSupport.log(io, CATALOG);
      reread();
      CatalogState state = read.state();
      tblId = state.tableId(id);
      prefix = state.allManifestPrefixes().getOrDefault(tblId, "");
      assertThat(state.conflictEncodingName()).isEqualTo(encoding);
      assertThat(state.sealedBlocks(tblId)).isEmpty();
      assertThat(state.snapshotManifests(tblId).get(pooling)).hasSize(1);
      shared = state.snapshotManifests(tblId).get(pooling).get(0);
      assertThat(state.snapshotManifests(tblId).get(head)).doesNotContain(shared);
      assertThat(base.currentSnapshot().snapshotId()).isEqualTo(head);

      byte[] record = rejected(append(withOtherRowIds(state.manifestPool(tblId).get(shared))),
          ProtoCodec.POOL_RESTATED);

      losePooledManifest(PoolLoss.EXPIRY);
      landACopy(record, mergesPast(encoding, PoolLoss.EXPIRY) ? ANOTHER_SNAPSHOTS_MANIFEST : null);
    }

    /**
     * A list that keeps its parent's manifests in another order, which its writer sends whole
     * (LogCatalog's manifestUpdates), merges past its base: the pool holds each manifest its
     * parent's inline list names with that list's entry on every version where it is inline.
     */
    @ParameterizedTest
    @ValueSource(strings = {BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME})
    void aListThatMovesTheManifestsItKeepsMergesPastItsBase(String encoding) {
      lists = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "0",
          LogCatalogProperties.CONFLICT_ENCODING, encoding));
      lists.createNamespace(Namespace.of("ns"));
      Table table = lists.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3")
          .create();
      table.newFastAppend().appendFile(dataFile("m0")).commit();
      table.newFastAppend().appendFile(dataFile("m1")).commit();
      long head = table.currentSnapshot().snapshotId();
      log = CatalogTestSupport.log(io, CATALOG);
      reread();
      CatalogState state = read.state();
      tblId = state.tableId(id);
      prefix = state.allManifestPrefixes().getOrDefault(tblId, "");
      List<String> kept = state.snapshotManifests(tblId).get(head);
      assertThat(kept).hasSize(2);
      shared = kept.get(0);
      // its list: the parent's two manifests, the other way round
      List<InlineDeltaCodec.DeltaUpdate> updates = new ArrayList<>(append(null));
      updates.add(new InlineDeltaCodec.RemoveManifestUpdate(NEW, new int[] {0, 1}));
      updates.add(new InlineDeltaCodec.AddManifestUpdate(
          NEW, state.manifestPool(tblId).get(kept.get(1)), prefix, 0));
      updates.add(new InlineDeltaCodec.AddManifestUpdate(
          NEW, state.manifestPool(tblId).get(kept.get(0)), prefix, 1));
      table.newFastAppend().appendFile(dataFile("m2")).commit();
      long moved = table.currentSnapshot().snapshotId();

      CatalogState landed = commit(updates).state();

      assertThat(judged(io)).isEmpty();
      List<String> list = landed.snapshotManifests(tblId).get(NEW);
      assertThat(list).hasSize(3);
      assertThat(list.subList(0, 2)).containsExactly(kept.get(1), kept.get(0));
      Table read = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id);
      assertThat(read.currentSnapshot().snapshotId()).isEqualTo(NEW);
      assertThat(read.currentSnapshot().parentId()).isEqualTo(moved);
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /**
     * Whether {@code encoding} admits a blind append on main's head where its table changed since
     * by {@code loss}: every encoding but the Lamport clocks, and concern-vector past an append to
     * main.
     */
    private boolean mergesPast(String encoding, PoolLoss loss) {
      return !encoding.equals(LamportEncoding.NAME)
          && !encoding.equals(LamportMinusPropertiesEncoding.NAME)
          && !(encoding.equals(ConcernVectorEncoding.NAME) && loss == PoolLoss.SEALED_BY_MAIN);
    }

    /**
     * Bug 130's table, paged in blocks of one sequence number behind a window of one: a snapshot
     * from before the table's upgrade to v3, sealed, whose list names a manifest without row ids;
     * a later inline list that pools it with them, inline still; and main's head, a rewrite that
     * dropped the manifest from its list. Also a branch on main's head, whose name another bucket
     * than main's holds.
     */
    private void tableWhoseInlineListPoolsASealedListsManifest(String encoding) {
      Map<String, String> properties = Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "1",
          LogCatalogProperties.CONFLICT_ENCODING, encoding);
      lists = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);
      lists.createNamespace(Namespace.of("ns"));
      Table table = lists.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2")
          .create();
      table.newFastAppend().appendFile(dataFile("p0")).commit();
      beforeUpgrade = table.currentSnapshot().snapshotId();
      table.updateProperties().set(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").commit();
      // A writer whose lists are files commits until the snapshot from before the upgrade seals
      // and its manifest leaves the pool
      LogCatalog files = LocalCatalogMode.APPEND_TM.catalog(io, WAREHOUSE, "c", properties);
      files.loadTable(id).newFastAppend().appendFile(dataFile("p1")).commit();
      files.loadTable(id).newFastAppend().appendFile(dataFile("p2")).commit();
      // An inline list after the upgrade pools the manifest with row ids; main's next list drops it
      Table inline = lists.loadTable(id);
      inline.newFastAppend().appendFile(dataFile("p3")).commit();
      pooling = inline.currentSnapshot().snapshotId();
      inline.newRewrite().deleteFile(dataFile("p0")).addFile(dataFile("p4")).commit();
      long head = inline.currentSnapshot().snapshotId();
      branch = java.util.stream.Stream.of("b", "c", "d", "e", "f", "g")
          .filter(name -> BucketHash.MURMUR3_X86_32.bucket(name,
                  LogCatalogProperties.DEFAULT_CONFLICT_REF_BUCKETS)
              != BucketHash.MURMUR3_X86_32.bucket("main",
                  LogCatalogProperties.DEFAULT_CONFLICT_REF_BUCKETS))
          .findFirst()
          .orElseThrow();
      inline.manageSnapshots().createBranch(branch, head).commit();

      log = CatalogTestSupport.log(io, CATALOG);
      reread();
      CatalogState state = read.state();
      tblId = state.tableId(id);
      prefix = state.allManifestPrefixes().getOrDefault(tblId, "");
      assertThat(state.conflictEncodingName()).isEqualTo(encoding);
      assertThat(state.sealedBlockOf(tblId, beforeUpgrade)).isNotNull();
      assertThat(state.sealedBlockOf(tblId, pooling)).isNull();
      List<ManifestFile> old = SnapshotPages.decodeLeaf(bringBack(beforeUpgrade).leaf, prefix)
          .manifests;
      assertThat(old).hasSize(1);
      shared = old.get(0).path();
      assertThat(state.snapshotManifests(tblId).get(pooling)).contains(shared);
      assertThat(state.snapshotManifests(tblId).get(head)).doesNotContain(shared);
      assertThat(base.currentSnapshot().snapshotId()).isEqualTo(head);
    }

    /** Takes the shared manifest out of the pool, by {@code loss}. */
    private void losePooledManifest(PoolLoss loss) {
      Table table = lists.loadTable(id);
      switch (loss) {
        case EXPIRY:
          table.expireSnapshots().expireSnapshotId(pooling).cleanExpiredFiles(false).commit();
          break;
        case SEALED_BY_MAIN:
          table.newFastAppend().appendFile(dataFile("p5")).commit();
          break;
        case SEALED_BY_BRANCH:
          table.newFastAppend().appendFile(dataFile("p5")).toBranch(branch).commit();
          break;
        default:
          throw new IllegalArgumentException("Unknown loss: " + loss);
      }
      assertThat(CatalogTestSupport.log(io, CATALOG).read().state().manifestPool(tblId))
          .doesNotContainKey(shared);
    }

    /**
     * Commits a record of {@code updates} bringing {@code back} back, which replay must reject as
     * {@code reason}, alone of the log's records; returns its bytes.
     */
    private byte[] rejected(List<InlineDeltaCodec.DeltaUpdate> updates, String reason,
        SnapshotPages.BroughtBack... back) {
      assertThatThrownBy(() -> commit(updates, back)).isInstanceOf(CommitFailedException.class);
      Map<java.util.UUID, Judged> rejected = judged(io);
      assertThat(rejected).hasSize(1);
      Judged judged = rejected.values().iterator().next();
      assertThat(judged.reasons()).containsExactly(reason);
      return judged.record();
    }

    /**
     * Lands a copy of {@code record}, rejected where it landed, at the log's tail: replay must
     * reject it there too, as {@code reason} if not null, and the table must not change.
     */
    private void landACopy(byte[] record, String reason) {
      String first = judged(io).get(LogEnvelope.decodeRecord(record).id()).reasons().get(0);
      Judged copies = TestCatalogRegressions.landACopy(io, record);
      assertThat(copies.applied()).as("a copy of a record rejected as '%s' applied", first)
          .isFalse();
      assertThat(copies.reasons()).hasSize(2);
      if (reason != null) {
        assertThat(copies.reasons().get(1)).isEqualTo(reason);
      }
      CatalogState state = CatalogTestSupport.log(io, CATALOG).read().state();
      assertThat(state.snapshotManifests(tblId)).doesNotContainKey(NEW);
      assertThat(state.manifestPool(tblId)).doesNotContainKey(shared);
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /** {@code pooled} with the first row id a v3 writer gives a manifest on {@link #base}. */
    private ManifestFile withOtherRowIds(ManifestFile pooled) {
      assertThat(pooled.firstRowId()).isNotEqualTo(base.nextRowId());
      return InlineDeltaCodec.manifestFile(pooled, pooled.path(), pooled.sequenceNumber(),
          pooled.minSequenceNumber(), base.nextRowId());
    }

    /** The catalog and the table as they are now. */
    private void reread() {
      read = log.read();
      base = ((org.apache.iceberg.HasTableOperations)
              LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id))
          .operations().current();
    }

    /** Sealed snapshot {@code snapshotId} with its proof, from its block's page. */
    private SnapshotPages.BroughtBack bringBack(long snapshotId) {
      SnapshotPages.SealedBlock block = read.state().sealedBlockOf(tblId, snapshotId);
      return SnapshotPages.bringBack(
          SnapshotPages.read(log.pages(), tblId, block, prefix), snapshotId, prefix);
    }

    /** The shared manifest's entry in the list {@code back} brings back. */
    private ManifestFile entryOf(SnapshotPages.BroughtBack back) {
      return SnapshotPages.decodeLeaf(back.leaf, prefix).manifests.stream()
          .filter(manifest -> manifest.path().equals(shared))
          .findFirst()
          .orElseThrow();
    }

    /**
     * A new snapshot {@link #NEW}, main's head, on the current one, blind, whose list is its
     * parent's, with {@code entry} if not null.
     */
    private List<InlineDeltaCodec.DeltaUpdate> append(ManifestFile entry) {
      List<InlineDeltaCodec.DeltaUpdate> updates = new ArrayList<>();
      updates.add(new InlineDeltaCodec.AddSnapshotUpdate(
          NEW, "", Map.of("operation", "append"), false, List.of(), 0L, null,
          entry != null ? entry.addedRowsCount() + entry.existingRowsCount() : 0L,
          base.currentSnapshot().snapshotId(), base.nextRowId(), null, Footprint.BLIND));
      updates.add(new InlineDeltaCodec.SetSnapshotRefUpdate("main", NEW, "branch", 0, 0L, 0L));
      if (entry != null) {
        updates.add(new InlineDeltaCodec.AddManifestUpdate(NEW, entry, prefix, 0));
      }
      return updates;
    }

    private Replica<CatalogState> commit(
        List<InlineDeltaCodec.DeltaUpdate> updates, SnapshotPages.BroughtBack... back) {
      byte[] delta = InlineDeltaCodec.encodeDelta(updates, base.lastUpdatedMillis() + 1, base);
      return new CatalogMutation(read)
          .updateTableInlineDelta(id, delta)
          .bringingBack(id, List.of(back))
          .commit(log);
    }
  }

  /**
   * Bug 186 (late copy passed parent check): a record whose new snapshot's parent its base held
   * sealed, which it does not bring back, is rejected (`sealed: parent <id>`), and a copy of it
   * landing later must be too (S2). Replay checks what is sealed where a record lands, and a
   * sealed snapshot comes back inline when another record brings it back (a tag on it); the line
   * check that keeps such a rejection one (SnapshotSealing.crossedSinceBase, Bug 179) covers a
   * parent whose block the line crossed after the record's base, not one it had crossed before.
   * So once a tag brought the parent back, a copy of the record applied under every merging
   * encoding. The state keeps no record of which snapshots were inline at a version, so a record
   * landing past its base now applies on a parent the line had passed at its base only where that
   * parent is its branch's head there: a ref held it inline at the base too, unless the branch was
   * reset onto it since, which the record's witness reads (SnapshotSealing.parentBehindTheLine).
   * Writers send no such record (they bring a sealed parent back), so it is made by hand: a new
   * branch's first snapshot on a sealed snapshot. The control is a writer's own: an append to a
   * branch whose head the line passed, landing after an append to main, merges as before.
   */
  @Nested
  class ARecordRejectedForASealedParent {
    private static final long NEW = 34L;
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final TableIdentifier id = TableIdentifier.of("ns", "t");
    private LogCatalog catalog;
    private CatalogLog log;
    private Replica<CatalogState> read;
    private org.apache.iceberg.TableMetadata base;
    private int tblId;

    @ParameterizedTest
    @ValueSource(strings = {LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
        ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME})
    void staysRejectedOnceAnotherRecordBringsTheParentBack(String encoding) {
      table(encoding);
      table().newFastAppend().appendFile(dataFile("s0")).commit();
      long parent = table().currentSnapshot().snapshotId();
      table().newFastAppend().appendFile(dataFile("s1")).commit();
      reread();
      assertThat(read.state().sealedBlockOf(tblId, parent)).isNotNull();

      // A new branch's first snapshot on the sealed parent, which the record does not bring back
      String branch = "c";
      byte[] record = rejected(appendTo(branch, parent), "sealed: parent " + parent);

      // A tag on the parent, in another ref bucket than the branch's, brings it back
      table().manageSnapshots().createTag(otherBucketThan(branch, "t", "u", "v"), parent).commit();
      assertThat(CatalogTestSupport.log(io, CATALOG).read().state().sealedBlockOf(tblId, parent))
          .isNull();

      Judged copies = landACopy(io, record);
      assertThat(copies.applied()).as("a copy of a record rejected for its sealed parent applied")
          .isFalse();
      assertThat(copies.reasons()).hasSize(2);
      if (!encoding.equals(LamportEncoding.NAME)
          && !encoding.equals(LamportMinusPropertiesEncoding.NAME)) {
        // the encoding admits it (it reads the branch's ref bucket, which the tag left alone)
        assertThat(copies.reasons().get(1))
            .isEqualTo("sealed: parent " + parent + ", behind the sealing line at its base");
      }
      Table table = table();
      assertThat(table.refs()).doesNotContainKey(branch);
      assertThat(table.snapshot(NEW)).isNull();
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /**
     * An append to a branch whose head the sealing line passed (a branch behind main) merges past
     * an append to main: its parent is still its branch's head where it lands, inline since its
     * base.
     */
    @ParameterizedTest
    @ValueSource(strings = {ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME,
        PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME})
    void anAppendToABranchBehindTheLineMergesPastItsBase(String encoding) {
      table(encoding);
      table().newFastAppend().appendFile(dataFile("s0")).commit();
      long head = table().currentSnapshot().snapshotId();
      String branch = otherBucketThan("main", "b", "c", "d", "e");
      table().manageSnapshots().createBranch(branch, head).commit();
      table().newFastAppend().appendFile(dataFile("s1")).commit();
      table().newFastAppend().appendFile(dataFile("s2")).commit();
      reread();
      long line = SnapshotPages.sealedThrough(base.lastSequenceNumber(), 1, 0);
      assertThat(SnapshotPages.blockOf(base.snapshot(head).sequenceNumber(), 1))
          .isLessThanOrEqualTo(line);
      List<InlineDeltaCodec.DeltaUpdate> updates = appendTo(branch, head);
      table().newFastAppend().appendFile(dataFile("s3")).commit();
      long mainHead = table().currentSnapshot().snapshotId();

      commit(updates);

      assertThat(judged(io)).isEmpty();
      Table table = table();
      assertThat(table.refs().get(branch).snapshotId()).isEqualTo(NEW);
      assertThat(table.snapshot(NEW).parentId()).isEqualTo(head);
      assertThat(table.currentSnapshot().snapshotId()).isEqualTo(mainHead);
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /** A v2 table paged in blocks of one sequence number, with no window. */
    private void table(String encoding) {
      catalog = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of(
          LogCatalogProperties.SNAPSHOT_BLOCK, "1", LogCatalogProperties.SNAPSHOT_WINDOW, "0",
          LogCatalogProperties.CONFLICT_ENCODING, encoding));
      catalog.createNamespace(Namespace.of("ns"));
      catalog.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2")
          .create();
      log = CatalogTestSupport.log(io, CATALOG);
    }

    private Table table() {
      return catalog.loadTable(id);
    }

    /** The catalog and the table as they are now. */
    private void reread() {
      read = log.read();
      tblId = read.state().tableId(id);
      base = ((org.apache.iceberg.HasTableOperations)
              LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id))
          .operations().current();
    }

    /** The first of {@code names} whose ref bucket is not {@code ref}'s. */
    private String otherBucketThan(String ref, String... names) {
      int buckets = LogCatalogProperties.DEFAULT_CONFLICT_REF_BUCKETS;
      return java.util.Arrays.stream(names)
          .filter(name -> BucketHash.MURMUR3_X86_32.bucket(name, buckets)
              != BucketHash.MURMUR3_X86_32.bucket(ref, buckets))
          .findFirst()
          .orElseThrow();
    }

    /** A new snapshot {@link #NEW} on {@code parent}, blind, that {@code branch} moves to. */
    private List<InlineDeltaCodec.DeltaUpdate> appendTo(String branch, long parent) {
      return List.of(
          new InlineDeltaCodec.AddSnapshotUpdate(
              NEW, "", Map.of("operation", "append"), false, List.of(), 0L, null, null,
              parent, null, null, Footprint.BLIND),
          new InlineDeltaCodec.SetSnapshotRefUpdate(branch, NEW, "branch", 0, 0L, 0L));
    }

    private Replica<CatalogState> commit(List<InlineDeltaCodec.DeltaUpdate> updates) {
      byte[] delta = InlineDeltaCodec.encodeDelta(updates, base.lastUpdatedMillis() + 1, base);
      return new CatalogMutation(read).updateTableInlineDelta(id, delta).commit(log);
    }

    /**
     * Commits a record of {@code updates}, which replay must reject as {@code reason}, alone of
     * the log's records; returns its bytes.
     */
    private byte[] rejected(List<InlineDeltaCodec.DeltaUpdate> updates, String reason) {
      assertThatThrownBy(() -> commit(updates)).isInstanceOf(CommitFailedException.class);
      Map<java.util.UUID, Judged> rejected = judged(io);
      assertThat(rejected).hasSize(1);
      Judged judged = rejected.values().iterator().next();
      assertThat(judged.reasons()).containsExactly(reason);
      return judged.record();
    }
  }

  /**
   * Bug 187 (late copy passed head check): a record admitted on a table changed since its base
   * builds its snapshot's list on its branch's head where it lands, which must have an inline list
   * (replay never reads a list file), and a copy of a record rejected for one without must stay
   * rejected (S2). The check read the head alone, and the head moves: once another writer that
   * inlines lists appended on the list-file head, sending its whole list, the head had an inline
   * list, and a copy of the record applied, its snapshot merged onto the new head. R, a fast
   * append by a writer that inlines lists, lands just after H1, an append to main by a writer that
   * writes list files; its writer has no retries, so its commit fails, and its manifest is
   * deleted. H2, an append to main by a writer that inlines lists, lands on H1; a copy of R lands
   * at the tail. Before the fix it applied under blind-append and partition-vector, and, for R's
   * append to a branch the table lacks (which lands on main's head, as Iceberg's retry does),
   * under concern-vector too, which reads only that branch's stamps; manifest-window's window
   * refused it (a snapshot without an inline list), and lamport and lamport-minus-properties judge
   * by the version. Now the merge needs, besides the head, each snapshot its branch added since the
   * record's base back to its parent to have an inline list (Landing.inlineSinceBase): that history
   * only grows while the record's witness holds (an advance adds a snapshot on the head; a reset
   * its witness reads), its snapshots stay (their removal or sealing the witness and the sealing
   * line refuse), and a list file never becomes inline.
   */
  @Nested
  class ARecordRejectedForAHeadWithoutAnInlineList {
    private final PagedLog log = new PagedLog();
    private final TableIdentifier id = log.id;
    private final InMemoryAtomicFileIO io = log.io;

    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#headCases")
    void staysRejectedOnceItsBranchsHeadHasAnInlineList(String encoding, String branch) {
      Map<String, String> properties = properties(encoding);
      LogCatalog writer = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties);
      writer.createNamespace(id.namespace());
      writer.createTable(id, SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(),
          Map.of(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2",
              // its writer gives up at the first rejection
              org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES, "0"));
      writer.loadTable(id).newFastAppend().appendFile(dataFile("a")).commit();
      long parent = writer.loadTable(id).currentSnapshot().snapshotId();
      LogCatalog listFiles = LocalCatalogMode.MEMLOG_TM.catalog(io, WAREHOUSE, "c", properties);
      LogCatalog other = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties);

      // R, kept as it is appended, just after H1
      long[] h1 = {0L};
      byte[] r = log.firstRecord(
          () -> {
            Table table = listFiles.loadTable(id);
            table.newFastAppend().appendFile(dataFile("h1")).commit();
            h1[0] = table.currentSnapshot().snapshotId();
          },
          () -> assertThatThrownBy(() -> {
            org.apache.iceberg.AppendFiles append =
                writer.loadTable(id).newFastAppend().appendFile(dataFile("r"));
            if (!branch.equals(org.apache.iceberg.SnapshotRef.MAIN_BRANCH)) {
              append.toBranch(branch);
            }
            append.commit();
          }).isInstanceOf(CommitFailedException.class));
      InlineDeltaCodec.DecodedDelta delta = log.delta(r);
      long snapshot = -1L;
      for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
        if (update instanceof InlineDeltaCodec.AddSnapshotUpdate) {
          InlineDeltaCodec.AddSnapshotUpdate add = (InlineDeltaCodec.AddSnapshotUpdate) update;
          assertThat(add.parentSnapshotId).as("R's parent").isEqualTo(parent);
          assertThat(add.manifestListSuffix).as("R's list, inline").isEmpty();
          snapshot = add.snapshotId;
        }
      }
      Replay.Result<CatalogState.Builder> landed = log.replay(LogEnvelope.decodeRecord(r).id());
      assertThat(landed.outcome()).as("R where it landed").isEqualTo(Replay.Outcome.REJECTED);
      Map<String, String> reasons = new java.util.LinkedHashMap<>();
      reasons.put("R where it landed", landed.rejection());

      // H2, on H1, with an inline list: H1's list is a file, so its writer sends its whole list
      Table table = other.loadTable(id);
      table.newFastAppend().appendFile(dataFile("h2")).commit();
      long h2 = table.currentSnapshot().snapshotId();
      assertThat(table.currentSnapshot().parentId()).isEqualTo(h1[0]);
      Map<Long, List<String>> lists = log.state().snapshotManifests(log.tableId());
      assertThat(lists).as("H1's list inline").doesNotContainKey(h1[0]);
      assertThat(lists).as("H2's list inline").containsKey(h2);
      reasons.put("a copy past H2", log.copyRejected(r));

      boolean lamport = encoding.equals(LamportEncoding.NAME)
          || encoding.equals(LamportMinusPropertiesEncoding.NAME);
      boolean window = encoding.equals(ManifestWindowEncoding.NAME);
      boolean onMain = branch.equals(org.apache.iceberg.SnapshotRef.MAIN_BRANCH);
      if (lamport) {
        assertThat(reasons.values()).as("judged by the version").doesNotContainNull()
            .noneMatch(why -> why.startsWith("merge:"));
      } else if (window) {
        assertThat(reasons.values()).containsOnly("window: a snapshot without an inline list");
      } else if (onMain && encoding.equals(ConcernVectorEncoding.NAME)) {
        // main's advance, which its witness reads
        assertThat(reasons.values()).containsOnly("ref: advanced");
      } else {
        assertThat(reasons).containsExactly(
            Map.entry("R where it landed",
                "merge: the head of its branch has no inline manifest list"),
            Map.entry("a copy past H2",
                "merge: its branch's history back to its parent has a snapshot without an inline"
                    + " manifest list"));
      }

      // The copy lands, and changes nothing
      log.log.append(r, null);
      Table read = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties).loadTable(id);
      long added = snapshot;
      assertThat(Lists.newArrayList(read.snapshots()))
          .noneMatch(s -> s.snapshotId() == added);
      if (!onMain) {
        assertThat(read.refs()).doesNotContainKey(branch);
      }
      assertThat(read.currentSnapshot().snapshotId()).isEqualTo(h2);
      assertThat(dataFiles(read)).containsExactly(
          "mem:///data/a.parquet", "mem:///data/h1.parquet", "mem:///data/h2.parquet");
      CheckpointRoundTrip.assertEveryCheckpoint(log.log);
    }

    /** A catalog's properties: {@code encoding}, no paging, no compaction. */
    private Map<String, String> properties(String encoding) {
      Map<String, String> properties = new HashMap<>();
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, "0");
      // no compaction: the log's records replay from its first checkpoint
      properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
      properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX
          + org.apache.iceberg.TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0");
      return properties;
    }
  }

  /**
   * {@link ARecordRejectedForAHeadWithoutAnInlineList}'s cases: each encoding, with an append to
   * main and to a branch the table lacks, in a ref bucket other than main's.
   */
  static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> headCases() {
    int buckets = LogCatalogProperties.DEFAULT_CONFLICT_REF_BUCKETS;
    String branch = java.util.stream.Stream.of("b", "c", "d", "e")
        .filter(name -> BucketHash.MURMUR3_X86_32.bucket(name, buckets)
            != BucketHash.MURMUR3_X86_32.bucket(
                org.apache.iceberg.SnapshotRef.MAIN_BRANCH, buckets))
        .findFirst()
        .orElseThrow();
    List<org.junit.jupiter.params.provider.Arguments> cases = new ArrayList<>();
    for (String encoding : List.of(LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
        ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME)) {
      for (String ref : List.of(org.apache.iceberg.SnapshotRef.MAIN_BRANCH, branch)) {
        cases.add(org.junit.jupiter.params.provider.Arguments.of(encoding, ref));
      }
    }
    return cases.stream();
  }

  /**
   * Bug 188 (absent branch read main's head): a record that appends to a branch the table lacks
   * where it lands is merged onto main's head (Landing re-parents its chain there, as Iceberg's
   * retry starts the branch from main), so the merge's checks of the head (an inline list, Bug
   * 187) and manifest-window's window (main's history back to the record's parent) read main's
   * head; but the record's witness read only its own branch's stamps, and main may be reset, or
   * the branch created, since, and a copy of a record rejected there must stay rejected (S2). R,
   * an append to a branch the table lacks by a writer that inlines lists, built on main's head P,
   * lands just after main is rolled back to Q, P's parent; its writer has no retries, so its
   * commit fails and its manifest is deleted. Then either main is set back to P, or another writer
   * appends to the branch, creating it on Q; a copy of R lands at the tail. Q is a list-file
   * snapshot (an inline-TM writer's), which Landing refused R for, or has an inline list, where
   * manifest-window's window refused R (its parent is not an ancestor of main's head) and the
   * other merging encodings merged it onto Q. Before the fix the copy applied in 7 of the 24
   * cases: main set back to P, under concern-vector, blind-append, partition-vector and
   * manifest-window (with Q inline, manifest-window alone); the branch created, under blind-append
   * and partition-vector. Now a record whose chain lands off the snapshot it was built on (its
   * branch absent, or moved since) reads main's resets (ConcernVectorEncoding.mainResets), so every
   * merging encoding refuses R where main was reset since its base, and its copies after.
   */
  @Nested
  class ARecordOnABranchTheTableLacks {
    private final PagedLog log = new PagedLog();
    private final TableIdentifier id = log.id;
    private final InMemoryAtomicFileIO io = log.io;
    private LogCatalog writer;
    private LogCatalog other;
    private Map<String, String> properties;

    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#absentBranchCases")
    void staysRejectedOnceMainOrItsBranchMoves(
        String encoding, boolean listFileQ, boolean created) {
      table(encoding);
      LogCatalog qWriter = (listFileQ ? LocalCatalogMode.MEMLOG_TM : LocalCatalogMode.MEMLOG_ML)
          .catalog(io, WAREHOUSE, "c", properties);
      qWriter.loadTable(id).newFastAppend().appendFile(dataFile("q")).commit();
      long q = qWriter.loadTable(id).currentSnapshot().snapshotId();
      writer.loadTable(id).newFastAppend().appendFile(dataFile("p")).commit();
      long p = writer.loadTable(id).currentSnapshot().snapshotId();
      String branch = absentBranch();

      // R, kept as it is appended, just after main's rollback to Q
      byte[] r = log.firstRecord(
          () -> other.loadTable(id).manageSnapshots().rollbackTo(q).commit(),
          () -> assertThatThrownBy(() -> writer.loadTable(id).newFastAppend()
              .appendFile(dataFile("r")).toBranch(branch).commit())
              .isInstanceOf(CommitFailedException.class));
      long added = -1L;
      for (InlineDeltaCodec.DeltaUpdate update : log.delta(r).updates) {
        if (update instanceof InlineDeltaCodec.AddSnapshotUpdate) {
          InlineDeltaCodec.AddSnapshotUpdate add = (InlineDeltaCodec.AddSnapshotUpdate) update;
          assertThat(add.parentSnapshotId).as("R's parent").isEqualTo(p);
          added = add.snapshotId;
        }
      }
      Replay.Result<CatalogState.Builder> landed = log.replay(LogEnvelope.decodeRecord(r).id());
      assertThat(landed.outcome()).as("R where it landed").isEqualTo(Replay.Outcome.REJECTED);

      if (created) {
        // another writer's append to the branch, which creates it on main's head, Q
        other.loadTable(id).newFastAppend().appendFile(dataFile("s")).toBranch(branch).commit();
      } else {
        other.loadTable(id).manageSnapshots().setCurrentSnapshot(p).commit();
      }
      String copy = log.copyRejected(r);
      if (!encoding.equals(LamportEncoding.NAME)
          && !encoding.equals(LamportMinusPropertiesEncoding.NAME)) {
        // main's reset since its base, which it reads; under concern-vector, its branch's
        // creation by another's append may come first
        assertThat(landed.rejection()).isEqualTo("ref: reset");
        if (encoding.equals(ConcernVectorEncoding.NAME) && created) {
          assertThat(copy).isIn("ref: reset", "ref: advanced");
        } else {
          assertThat(copy).isEqualTo("ref: reset");
        }
      }

      log.log.append(r, null);
      Table read = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties).loadTable(id);
      long gone = added;
      assertThat(Lists.newArrayList(read.snapshots())).noneMatch(s -> s.snapshotId() == gone);
      if (!created) {
        assertThat(read.refs()).doesNotContainKey(branch);
      }
      CheckpointRoundTrip.assertEveryCheckpoint(log.log);
    }

    /**
     * A first append to a branch the table lacks, past an append to main (main advanced, not
     * reset), merges onto main's head, as Iceberg's retry starts the branch, under every encoding
     * that merges a record past an advance of another branch.
     */
    @ParameterizedTest
    @ValueSource(strings = {ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME,
        PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME})
    void aFirstAppendMergesOntoMainsHeadPastAnAppendToMain(String encoding) {
      table(encoding);
      writer.loadTable(id).newFastAppend().appendFile(dataFile("p")).commit();
      long p = writer.loadTable(id).currentSnapshot().snapshotId();
      String branch = absentBranch();
      long[] m = {0L};
      log.firstRecord(
          () -> {
            Table table = other.loadTable(id);
            table.newFastAppend().appendFile(dataFile("m")).commit();
            m[0] = table.currentSnapshot().snapshotId();
          },
          () -> writer.loadTable(id).newFastAppend().appendFile(dataFile("r")).toBranch(branch)
              .commit());
      Table read = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties).loadTable(id);
      org.apache.iceberg.Snapshot head = read.snapshot(read.refs().get(branch).snapshotId());
      assertThat(head.parentId()).as("R's snapshot, on main's head").isEqualTo(m[0]);
      assertThat(read.snapshot(m[0]).parentId()).isEqualTo(p);
      CheckpointRoundTrip.assertEveryCheckpoint(log.log);
    }

    /**
     * Two first appends to one branch the table lacks: the second, landing where the first created
     * the branch, merges onto the first's snapshot, as Iceberg's retry appends to the branch it
     * finds, under every encoding that merges a blind append past its branch's advances
     * (concern-vector reads them).
     */
    @ParameterizedTest
    @ValueSource(strings = {ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME,
        PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME})
    void twoFirstAppendsToOneBranchMerge(String encoding) {
      table(encoding);
      writer.loadTable(id).newFastAppend().appendFile(dataFile("p")).commit();
      String branch = absentBranch();
      long[] first = {0L};
      byte[] r = log.firstRecord(
          () -> {
            Table table = other.loadTable(id);
            table.newFastAppend().appendFile(dataFile("s")).toBranch(branch).commit();
            first[0] = table.refs().get(branch).snapshotId();
          },
          () -> {
            try {
              writer.loadTable(id).newFastAppend().appendFile(dataFile("r")).toBranch(branch)
                  .commit();
            } catch (CommitFailedException e) {
              // concern-vector: the branch advanced, which it reads
            }
          });
      Replay.Result<CatalogState.Builder> landed = log.replay(LogEnvelope.decodeRecord(r).id());
      if (encoding.equals(ConcernVectorEncoding.NAME)) {
        assertThat(landed.rejection()).isEqualTo("ref: advanced");
        return;
      }
      assertThat(landed.outcome()).isEqualTo(Replay.Outcome.APPLIED);
      Table read = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties).loadTable(id);
      assertThat(read.snapshot(read.refs().get(branch).snapshotId()).parentId())
          .as("R's snapshot, on the first's").isEqualTo(first[0]);
      CheckpointRoundTrip.assertEveryCheckpoint(log.log);
    }

    /** A v2 table under {@code encoding}, unpaged, whose commits give up at the first rejection. */
    private void table(String encoding) {
      properties = new HashMap<>();
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, "0");
      // no compaction: the log's records replay from its first checkpoint
      properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
      properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX
          + org.apache.iceberg.TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0");
      writer = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties);
      writer.createNamespace(id.namespace());
      writer.createTable(id, SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(),
          Map.of(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2",
              org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES, "0"));
      other = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties);
    }

    /** A branch name in a ref bucket other than main's. */
    private String absentBranch() {
      int buckets = LogCatalogProperties.DEFAULT_CONFLICT_REF_BUCKETS;
      return java.util.stream.Stream.of("b", "c", "d", "e")
          .filter(name -> BucketHash.MURMUR3_X86_32.bucket(name, buckets)
              != BucketHash.MURMUR3_X86_32.bucket(
                  org.apache.iceberg.SnapshotRef.MAIN_BRANCH, buckets))
          .findFirst()
          .orElseThrow();
    }
  }

  /**
   * {@link ARecordOnABranchTheTableLacks}'s cases: each encoding; Q a list-file snapshot or with
   * an inline list; main set back to P, or the branch created on Q.
   */
  static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> absentBranchCases() {
    List<org.junit.jupiter.params.provider.Arguments> cases = new ArrayList<>();
    for (String encoding : List.of(LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
        ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
        ManifestWindowEncoding.NAME)) {
      for (boolean listFileQ : List.of(true, false)) {
        for (boolean created : List.of(false, true)) {
          cases.add(org.junit.jupiter.params.provider.Arguments.of(encoding, listFileQ, created));
        }
      }
    }
    return cases.stream();
  }

  /**
   * A record replay rejected: its bytes, as it first landed; why, at each copy replay judged; and
   * whether one of its copies applied.
   */
  record Judged(byte[] record, List<String> reasons, boolean applied) {}

  /**
   * What replay of the catalog object {@link #CATALOG} of {@code io} did with each record it
   * rejected anywhere in it.
   */
  private static Map<java.util.UUID, Judged> judged(InMemoryAtomicFileIO io) {
    org.intentlog.LogView view;
    try (InputStream in = io.newInputFile(CATALOG).newStream()) {
      view = AtomicFileLog.decode(in.readAllBytes());
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    byte[][] judging = {null};
    List<byte[]> records = view.records();
    Iterable<byte[]> each = () -> new Iterator<>() {
      private int next = 0;

      @Override
      public boolean hasNext() {
        return next < records.size();
      }

      @Override
      public byte[] next() {
        judging[0] = records.get(next++);
        return judging[0];
      }
    };
    Map<java.util.UUID, List<String>> reasons = new HashMap<>();
    Map<java.util.UUID, byte[]> bytes = new HashMap<>();
    Replay.Result<CatalogState.Builder> replayed = Replay.replay(CatalogStateMachine.INSTANCE,
        view.checkpoint().orElse(null), each, null, (rejected, reason) -> {
          reasons.computeIfAbsent(rejected, k -> new ArrayList<>()).add(reason);
          bytes.putIfAbsent(rejected, judging[0]);
        });
    Map<java.util.UUID, Judged> judged = new HashMap<>();
    reasons.forEach((rejected, why) -> judged.put(rejected,
        new Judged(bytes.get(rejected), why, !replayed.committed().mayApply(rejected))));
    return judged;
  }

  /**
   * Lands a copy of {@code record}, which replay rejected where it landed, at the tail of the
   * catalog object {@link #CATALOG} of {@code io}, and returns what replay did with it and its
   * copies.
   */
  private static Judged landACopy(InMemoryAtomicFileIO io, byte[] record) {
    AtomicFileLog file = new AtomicFileLog(io, CATALOG);
    file.append(record, file.read().tail());
    return judged(io).get(LogEnvelope.decodeRecord(record).id());
  }

  /**
   * Bug 131 (sealed window misreported as ancestry): manifest-window judges a record on a changed
   * table by the snapshots its branch took since the record's parent, walking back from the head;
   * a branch the record creates lands on main's head, so the walk starts there. On a paged table
   * the walk met snapshots sealed since, and said "its parent is not an ancestor of its branch's
   * head", where the record needed sealed snapshots it could not read: replay's check of what a
   * record needs sealed walks from the branch's own head, which a new branch has none of. The
   * rebase oracle's paged twin found it in round p20-r0 (gap plan 2.9), as Bug 129's kind: the
   * twin rejected an append to a new branch that its unpaged subject merged, for a reason that is
   * not sealed. The walk now says it reached a sealed snapshot ({@code sealed: window reaches}).
   */
  @Nested
  class ASealedWindowSaysSealed {
    @Test
    void anAppendCreatingABranchBehindAWindowOfSealedSnapshots() {
      // round p20-r0, rebase.2
      TestRebaseProperties.verify(ManifestWindowEncoding.NAME, 3, true, LocalCatalogMode.CAS_ML,
          true, false, List.of(),
          List.of(cmd(TableScript.Kind.STATISTICS, 6, 9, 10),
              cmd(TableScript.Kind.OVERWRITE_PARTITION, 2, 5, 4),
              cmd(TableScript.Kind.INSERT_ROW_DELTA, 4, 0, 4),
              cmd(TableScript.Kind.EXPIRE_SNAPSHOTS, 4, 11, 1),
              cmd(TableScript.Kind.CHECKPOINT_APPEND, 6, 3, 10),
              cmd(TableScript.Kind.ADD_COLUMN, 4, 3, 10),
              cmd(TableScript.Kind.CREATE_BRANCH, 11, 10, 2),
              cmd(TableScript.Kind.UPDATE_COLUMN, 3, 1, 8)),
          List.of(cmd(TableScript.Kind.INSERT_ROW_DELTA, 3, 0, 8),
              cmd(TableScript.Kind.POSITION_DELETE, 6, 6, 2)),
          cmd(TableScript.Kind.BRANCH_APPEND, 6, 11, 1), new int[] {1, 0});
    }
  }

  /**
   * Bug 132 (staged snapshot merged as main's): a staged snapshot (an append's {@code
   * stageOnly()}, no ref moving to it) names no branch in its record, so the merge took it for
   * main's: its parent main's head where it lands, its totals counted from there. Iceberg stages it
   * on its producer's branch: the parent is that branch's head (main's if the table lacks it), the
   * totals count from that head (from 0 if it has none). A snapshot staged on a branch the table
   * lacks merged onto a table changed elsewhere with totals counted from main's head; one staged on
   * a branch at main's head merged onto its old parent past an append to that branch, where
   * Iceberg's retry builds on the append. The merge refused a staged snapshot only once main had
   * moved. Found by the rebase oracle once TableScript staged on branches (gap plan 2.8). A
   * staged snapshot now merges nowhere: its record applies only on its base, and a conflict is
   * retried as Iceberg retries it.
   */
  @Nested
  class AStagedSnapshotNamesNoBranch {
    private final List<String> encodings = List.of(ManifestWindowEncoding.NAME,
        ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME);

    private void raced(List<TableScript.Cmd> prefix, List<TableScript.Cmd> window,
        TableScript.Cmd r) {
      for (String encoding : encodings) {
        for (int version = 2; version <= 3; version++) {
          TestRebaseProperties.verify(encoding, version, false, LocalCatalogMode.COMPACT_ML,
              prefix, window, r);
        }
      }
    }

    @Test
    void stagedOnABranchTheTableLacks() {
      // staged on b0 (STAGED_APPEND with b % 4 == 2), which no ref names; a property set races it
      raced(List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)),
          List.of(cmd(TableScript.Kind.SET_PROPERTY, 0, 0, 0)),
          cmd(TableScript.Kind.STAGED_APPEND, 0, 2, 0));
    }

    /**
     * Bug 134 (staged snapshot on new parent merged): a table transaction appends, then stages a
     * snapshot on a branch the table lacks, whose parent is then the transaction's own append
     * (main's head); the merge's check of a staged snapshot looked for a chain no branch starts,
     * and this one's chain starts at the append main moves to, so the record merged past a
     * property set, its staged snapshot's totals counted from the append's, not from 0 as Iceberg
     * counts them (the staged branch has no head). Found by the rebase oracle's transaction
     * property (round p27-s).
     */
    @Test
    void stagedInATransactionOnItsOwnAppend() {
      List<TableScript.Cmd> transaction = List.of(cmd(TableScript.Kind.TRANSACTION, 1, 0, 0),
          cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
          cmd(TableScript.Kind.STAGED_APPEND, 0, 2, 0),
          cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0));
      for (String encoding : List.of(LamportMinusPropertiesEncoding.NAME, ManifestWindowEncoding.NAME,
          ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME)) {
        for (int version = 2; version <= 3; version++) {
          for (boolean pinned : new boolean[] {true, false}) {
            TestRebaseProperties.verifyStep(encoding, version, false, LocalCatalogMode.COMPACT_ML,
                pinned, false, List.of(), List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0)),
                List.of(cmd(TableScript.Kind.SET_PROPERTY, 0, 0, 0)), transaction, null);
          }
        }
      }
    }

    @Test
    void stagedOnABranchAnAppendAdvances() {
      // b0 created at main's head; an append to b0 races the snapshot staged on it
      raced(List.of(cmd(TableScript.Kind.FAST_APPEND, 0, 0, 0),
              cmd(TableScript.Kind.CREATE_BRANCH, 0, 0, 0)),
          List.of(cmd(TableScript.Kind.BRANCH_APPEND, 0, 0, 1)),
          cmd(TableScript.Kind.STAGED_APPEND, 0, 2, 1));
    }
  }

  /**
   * A record of {@code action} on {@code file} fails the read, naming the record, its check
   * throwing as a value the format leaves undefined; skipped by its id, the log reads on to a
   * well-formed record after it. (Bugs 140, 141.)
   */
  static void undefined(byte[] file, ProtoCodec.Action action) {
    CatalogState before = TestProtoActions.apply(file).state();
    assertThatThrownBy(() -> action.verify(before.toBuilder()))
        .isInstanceOf(ProtoCodec.UndefinedValueException.class);
    ProtoCodec.Transaction txn = TestProtoActions.txn(action);
    assertThatThrownBy(() -> TestProtoActions.apply(file, txn))
        .isInstanceOfSatisfying(org.intentlog.UnreadableRecordException.class,
            e -> assertThat(e.recordId()).isEqualTo(txn.id()));

    ProtoCodec.Transaction next = TestProtoActions.txn(
        TestProtoActions.createNs(99, 0, "next", before.namespaceVersion(CatalogState.ROOT_ID)));
    org.intentlog.LogView view = AtomicFileLog.decode(file);
    List<byte[]> records = new ArrayList<>(view.records());
    records.add(ProtoCodec.encodeTransaction(txn));
    records.add(ProtoCodec.encodeTransaction(next));
    org.intentlog.Replay.Result<CatalogState.Builder> skipped = org.intentlog.Replay.replay(
        CatalogStateMachine.forCatalog(false, java.util.Set.of(txn.id())),
        view.checkpoint().orElseThrow(), records, txn.id());
    assertThat(skipped.rejection()).isEqualTo(org.intentlog.Replay.SKIPPED);
    assertThat(skipped.committed().build().contains(next.id())).as("the next record").isTrue();
  }

  /**
   * Bug 140 (drop of nothing applied): a drop, rename or update of a namespace, table or view
   * gives the version its writer read, and replay compared it with the entry's version where the
   * record lands, which is -1 for an entry that is gone. A record that gave -1 matched an entry
   * that was not there, and applied: a drop of nothing bumped the root namespace's version and
   * removals, and a rename of nothing its destination's version too. No writer sends one (what it
   * drops, renames or updates it read, at a version of 0 or more), and a later implementation
   * might give one a meaning (a "force drop", say), so replay now fails the read on it, naming the
   * record, wherever it lands, rather than decide it one way; an operator may skip it by its id.
   * Found writing the manual's DropTable page.
   */
  @Nested
  class AVersionOfMinusOneForWhatIsGone {
    // db (namespace 1) at version 2, holding table t (1) and view v (1); ids 9 are gone
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .tbl(1, 1, "t", 3, "s3://bucket/t/v3.metadata.json")
        .view(1, 1, "v", 1, TestViewActions.pointer("s3://bucket/v/v1.metadata.json"))
        .build();

    @Test
    void aDropOfANamespaceThatIsGone() {
      undefined(file, new ProtoCodec.DropNamespaceAction(9, -1));
    }

    @Test
    void aDropOfATableThatIsGone() {
      undefined(file, new ProtoCodec.DropTableAction(9, -1));
    }

    @Test
    void aRenameOfATableThatIsGone() {
      undefined(file, new ProtoCodec.RenameTableAction(9, -1, 1, 2, "u"));
    }

    @Test
    void aDropOfAViewThatIsGone() {
      undefined(file, new ProtoCodec.DropViewAction(9, -1));
    }

    @Test
    void anUpdateOfAViewThatIsGone() {
      undefined(file, new ProtoCodec.UpdateViewAction(
          9, -1, TestViewActions.pointer("s3://bucket/w/v1.metadata.json")));
    }

    @Test
    void aRenameOfAViewThatIsGone() {
      undefined(file, new ProtoCodec.RenameViewAction(9, -1, 1, false, 2, "w"));
    }

    @Test
    void aDropOfAnEntryThatIsThere() {
      undefined(file, new ProtoCodec.DropTableAction(1, -1));
      undefined(file, new ProtoCodec.DropNamespaceAction(1, -1));
      undefined(file, new ProtoCodec.DropNamespaceAction(CatalogState.ROOT_ID, -1));
    }

    /** A table's reads and updates at -1, under every encoding. */
    @Test
    void aReadOrUpdateOfATableThatIsThere() {
      TableIdentifier ident = TableIdentifier.of(Namespace.of("db"), "t");
      for (String encoding : List.of(LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
          ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
          ManifestWindowEncoding.NAME)) {
        CasFileIO io = new CasFileIO();
        FileIOCatalog c = catalog(io, 100, Map.of(
            LogCatalogProperties.CONFLICT_ENCODING, encoding, "fileio.catalog.inline", "true"));
        c.createNamespace(ident.namespace());
        c.createTable(ident, SCHEMA).newFastAppend().appendFile(file("a")).commit();
        CatalogState state = CatalogTestSupport.log(io, "mem:///wh/catalog").read().state();
        int id = state.tableId(ident);
        for (ProtoCodec.Action action : List.of(
            new ProtoCodec.ReadTableAction(id, -1, List.of("main")),
            new ProtoCodec.ReadTableAction(id, -1),
            new ProtoCodec.UpdateTableLocationAction(id, -1, "mem:///wh/db/t/x.metadata.json"),
            ProtoCodec.UpdateTableInlineAction.delta(
                id, -1, CatalogTestSupport.propertyDelta("k", "v", 1L)))) {
          assertThatThrownBy(() -> action.verify(state.toBuilder())).as(encoding + " " + action)
              .isInstanceOf(ProtoCodec.UndefinedValueException.class);
        }
      }
    }
  }

  /**
   * Bug 141 (namespace at -1 unchecked): a versioned property change, and a create or rename
   * bound by the namespace's version, gives the version its writer read of the namespace, or -1
   * for a namespace its own record creates, which it names by that create's late-bound id. Replay
   * skipped the check for any -1, whatever the id: one that named a namespace that exists applied
   * over every change to it, and one that named a namespace that is gone stored a property, or put
   * a table, under an id no namespace has, or threw as it applied. A writer sends -1 only with a late-bound id, and a late-bound id only with -1; any
   * other pairing, by version or by name, now fails the read, naming the record, as a value no
   * writer sends and a later implementation might give a meaning; an operator may skip it by its
   * id. Found writing the manual's SetNamespaceProperty page.
   */
  @Nested
  class ANamespaceNamedWithoutItsVersion {
    // db (namespace 1) at version 2, with owner = alice; id 9 is gone
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .prop(1, "owner", "alice")
        .build();

    @Test
    void aSetOnANamespaceThatIsThere() {
      undefined(file, new ProtoCodec.SetNamespacePropertyAction(1, -1, "owner", "bob"));
    }

    @Test
    void aRemovalOnANamespaceThatIsThere() {
      undefined(file, new ProtoCodec.RemoveNamespacePropertyAction(1, -1, "owner"));
    }

    @Test
    void aSetOnANamespaceThatIsGone() {
      undefined(file, new ProtoCodec.SetNamespacePropertyAction(9, -1, "k", "v"));
    }

    @Test
    void aLateBoundNamespaceWithAVersion() {
      CatalogState state = TestProtoActions.apply(file).state();
      assertThatThrownBy(() -> new ProtoCodec.SetNamespacePropertyAction(-1, 0, "k", "v")
              .verify(state.toBuilder()))
          .isInstanceOf(ProtoCodec.UndefinedValueException.class);
      assertThatThrownBy(() -> new ProtoCodec.RemoveNamespacePropertyAction(-1, 0, "k")
              .verify(state.toBuilder()))
          .isInstanceOf(ProtoCodec.UndefinedValueException.class);
    }

    @Test
    void aCreateByVersionInANamespaceThatIsThere() {
      undefined(file, TestProtoActions.createTbl(1, 1, "u", -1, "s3://bucket/u/v1.metadata.json"));
    }

    @Test
    void aCreateByVersionInANamespaceThatIsGone() {
      undefined(file, TestProtoActions.createTbl(1, 9, "u", -1, "s3://bucket/u/v1.metadata.json"));
      undefined(file, TestProtoActions.createNs(2, 9, "x", -1));
    }

    @Test
    void aCreateByNameInANamespaceThatIsThere() {
      // by name, -1 is a namespace the record creates too
      undefined(file, new ProtoCodec.CreateNamespaceAction(-1, 1, true, -1, "x"));
      undefined(file, new ProtoCodec.CreateTableAction(-1, 1, true, -1, "u",
          "s3://bucket/u/v1.metadata.json"));
    }

    @Test
    void aRenameByVersionIntoANamespaceThatIsGone() {
      byte[] withTable = TestProtoActions.catalog()
          .ns(1, 0, "db", 2)
          .tbl(1, 1, "t", 3, "s3://bucket/t/v3.metadata.json")
          .build();
      undefined(withTable, TestProtoActions.renameTbl(1, 3, 9, -1, "u"));
    }

    @Test
    void aNamespaceItsRecordCreatesTakesProperties() {
      // x (namespace 2) created under the root (version 0), late-bound, with a property
      ProtoCodec.Transaction txn = TestProtoActions.txn(
          TestProtoActions.createNs(2, 0, "x", 0),
          TestProtoActions.setNsProp(2, "k", "v"));
      Replica<CatalogState> after = TestProtoActions.apply(file, txn);
      assertThat(after.committed().contains(txn.id())).as("landed").isTrue();
      assertThat(after.state().namespaceProperties(Namespace.of("x"))).containsEntry("k", "v");
    }
  }

  /**
   * Replays {@code file} (namespace 1) with a record of {@code
   * intention}, then a well-formed one: the read fails, naming the record; skipping it, replay
   * rejects it unread and applies the next.
   */
  static void unreadable(byte[] file, byte[] intention) {
    org.intentlog.LogView view = AtomicFileLog.decode(file);
    List<byte[]> records = new ArrayList<>(view.records());
    java.util.UUID bad = UuidV7.newUuidV7();
    records.add(org.intentlog.wire.LogEnvelope.encodeRecord(bad, intention));
    ProtoCodec.Transaction after = TestProtoActions.txn(TestProtoActions.setNsProp(1, "k", "v"));
    records.add(ProtoCodec.encodeTransaction(after));
    byte[] checkpoint = view.checkpoint().orElseThrow();

    assertThatThrownBy(() -> CatalogTestSupport.replay(AtomicFileLog.encode(checkpoint, records)))
        .isInstanceOfSatisfying(org.intentlog.UnreadableRecordException.class,
            e -> assertThat(e.recordId()).isEqualTo(bad));

    org.intentlog.Replay.Result<CatalogState.Builder> skipped = org.intentlog.Replay.replay(
        CatalogStateMachine.forCatalog(false, java.util.Set.of(bad)), checkpoint, records, bad);
    assertThat(skipped.outcome()).isEqualTo(org.intentlog.Replay.Outcome.REJECTED);
    assertThat(skipped.rejection()).isEqualTo(org.intentlog.Replay.SKIPPED);
    assertThat(skipped.committed().build().contains(bad)).isFalse();
    assertThat(skipped.committed().build().contains(after.id())).as("the next record").isTrue();
  }

  /** An Intention of one Action whose oneof member {@code type} holds {@code body}. */
  static byte[] intentionOf(int type, byte[] body) throws java.io.IOException {
    ByteArrayOutputStream action = new ByteArrayOutputStream();
    org.intentlog.wire.ProtoWire.writeLengthDelimited(action, type, body);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    org.intentlog.wire.ProtoWire.writeLengthDelimited(out, 3, action.toByteArray());
    return out.toByteArray();
  }

  /** The bytes of an intention of {@code action}, which decodes; its payload may not. */
  static byte[] intentionOf(ProtoCodec.Action action) {
    return ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(action)));
  }

  /**
   * Bug 142 (undecodable record failed replay): a record whose bytes do not decode (a field cut
   * short, a wire type protobuf does not have, a length below zero, a required codec missing, a
   * delta that does not decode) threw out of replay as whatever its decoder threw, naming no
   * record, and a length near 2^31 tried to allocate that much and killed the JVM. A record's frame
   * checks, so its bytes are what its writer wrote, and another engine (a newer build) may apply
   * it: replay must not reject it, or the engines' states could part. Replay now fails the read
   * with an UnreadableRecordException naming the record, the length readers refuse a negative
   * length or one past the end without allocating it, and an operator who knows no engine can
   * apply the record may have replay skip it by its id ({@code fileio.catalog.replay.skip}). Found
   * writing the manual's CreateTableInline page.
   */
  @Nested
  class ARecordThatDoesNotDecode {
    // db (namespace 1) at version 2, holding inline table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .inlineTbl(1, 1, "t", 3, CatalogTestSupport.newInlineTable("s3://bucket/db/t"),
            CatalogTestSupport.inlineTableCodec(), "s3://bucket/db/t/metadata/")
        .build();

    private void unreadable(byte[] intention) {
      TestCatalogRegressions.unreadable(file, intention);
    }

    private byte[] intention(int type, byte[] body) throws java.io.IOException {
      return intentionOf(type, body);
    }

    private byte[] intention(ProtoCodec.Action action) {
      return intentionOf(action);
    }

    @Test
    void aCreateTableInlineWithoutItsCodec() throws java.io.IOException {
      ByteArrayOutputStream body = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeVarint(body, 1, -1);
      org.intentlog.wire.ProtoWire.writeVarint(body, 3, 1);
      org.intentlog.wire.ProtoWire.writeVarint(body, 9, 0);
      org.intentlog.wire.ProtoWire.writeString(body, 5, "u");
      org.intentlog.wire.ProtoWire.writeBytes(body, 6,
          CatalogTestSupport.newInlineTable("s3://bucket/db/u"));
      unreadable(intention(10, body.toByteArray()));
    }

    @Test
    void anActionCutShort() throws java.io.IOException {
      byte[] whole = intention(6, new byte[] {0x08, 0x01, 0x10, 0x03});
      unreadable(java.util.Arrays.copyOf(whole, whole.length - 2));
    }

    @Test
    void aLengthBelowZero() {
      // Intention.actions, length -1 as a 5-byte varint
      unreadable(new byte[] {0x1a, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x0f});
    }

    @Test
    void aLengthPastTheEnd() {
      // Intention.actions, length 2^31 - 1, with 2 bytes after it: refused, never allocated
      unreadable(new byte[] {0x1a, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x07, 0x08,
          0x01});
    }

    @Test
    void aWireTypeProtobufDoesNotHave() throws java.io.IOException {
      // a DropTable whose body has a field of wire type 6
      unreadable(intention(6, new byte[] {0x08, 0x01, 0x10, 0x03, 0x1e, 0x00}));
    }

    @Test
    void anUpdateWhoseDeltaDoesNotDecode() {
      // a delta of one update cut short, on the version the table is at
      unreadable(intention(
          ProtoCodec.UpdateTableInlineAction.delta(1, 3, new byte[] {0x0a, 0x7f, 0x01, 0x02})));
    }

    @Test
    void anUpdateWhoseDeltaHasALengthBelowZeroOrPastTheEnd() {
      unreadable(intention(ProtoCodec.UpdateTableInlineAction.delta(1, 3,
          new byte[] {0x0a, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x0f})));
      unreadable(intention(ProtoCodec.UpdateTableInlineAction.delta(1, 3,
          new byte[] {0x0a, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x07, 0x01})));
    }

    @Test
    void aCreateWhoseDeltaDoesNotDecode() {
      unreadable(intention(new ProtoCodec.CreateTableInlineAction(-1, 1, true, 0, "u",
          CatalogTestSupport.newInlineTable("s3://bucket/db/u"),
          CatalogTestSupport.inlineTableCodec(), new byte[] {0x0a, 0x7f, 0x01, 0x02})));
    }

    /**
     * Through a catalog: one that reads the log strictly fails on the record, one given its id
     * (fileio.catalog.replay.skip) reads and commits, and once its commit has replaced the catalog
     * object with a checkpoint past the record, a strict reader reads again.
     */
    @Test
    void anOperatorSkipsItByItsId() {
      CasFileIO io = new CasFileIO();
      Namespace ns = Namespace.of("ns");
      catalog(io).createNamespace(ns); // CAS only: the object is a checkpoint
      String object = "mem:///wh/catalog";
      org.intentlog.LogView view = AtomicFileLog.decode(io.files.get(object));
      List<byte[]> records = new ArrayList<>(view.records());
      java.util.UUID bad = UuidV7.newUuidV7();
      records.add(org.intentlog.wire.LogEnvelope.encodeRecord(bad, new byte[] {0x1a, 0x7f}));
      io.files.put(object, AtomicFileLog.encode(view.checkpoint().orElseThrow(), records));

      assertThatThrownBy(() -> catalog(io).listNamespaces())
          .hasStackTraceContaining("Cannot replay record " + bad);

      FileIOCatalog skipping =
          catalog(io, 0, Map.of(LogCatalogProperties.REPLAY_SKIP, " " + bad + " ,"));
      assertThat(skipping.listNamespaces()).containsExactly(ns);
      skipping.createNamespace(Namespace.of("other"));

      assertThat(catalog(io).listNamespaces()).containsExactlyInAnyOrder(ns, Namespace.of("other"));
    }

    @Test
    void theSkipListIsRecordIds() {
      assertThatThrownBy(() -> LogCatalogProperties.skippedRecords(
              Map.of(LogCatalogProperties.REPLAY_SKIP, "not-a-uuid")))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(LogCatalogProperties.REPLAY_SKIP);
    }
  }

  /**
   * Bug 143 (gone view explained as version): an UpdateView, DropView or RenameView whose view was
   * dropped since its writer's read was rejected as {@code view: version}, as if another writer had
   * changed the view, where a table's or a namespace's action says {@code gone}: conflict counts
   * by reason took a drop for a change. Each now says {@code view: gone} for a view that is gone,
   * and {@code view: version} for one that moved. Found as the manual's view pages were planned.
   */
  @Nested
  class AGoneViewSaysGone {
    // db (namespace 1) at version 2, holding view v (1) at version 3; view 9 is gone
    private final CatalogState state = TestProtoActions.apply(TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .view(1, 1, "v", 3, TestViewActions.pointer("s3://bucket/v/v3.metadata.json"))
        .build()).state();

    private String explain(ProtoCodec.Action action) {
      assertThat(action.verify(state.toBuilder())).as("fails its check").isFalse();
      return action.explain(state.toBuilder());
    }

    @Test
    void eachViewActionSaysGone() {
      CatalogState.ViewMetadataRef next = TestViewActions.pointer("s3://b/w/v4.json");
      assertThat(explain(new ProtoCodec.UpdateViewAction(9, 3, next))).isEqualTo("view: gone");
      assertThat(explain(new ProtoCodec.DropViewAction(9, 3))).isEqualTo("view: gone");
      assertThat(explain(new ProtoCodec.RenameViewAction(9, 3, 1, false, 2, "w")))
          .isEqualTo("view: gone");
    }

    @Test
    void eachViewActionSaysVersionForAViewThatMoved() {
      CatalogState.ViewMetadataRef next = TestViewActions.pointer("s3://b/w/v4.json");
      assertThat(explain(new ProtoCodec.UpdateViewAction(1, 2, next))).isEqualTo("view: version");
      assertThat(explain(new ProtoCodec.DropViewAction(1, 2))).isEqualTo("view: version");
      assertThat(explain(new ProtoCodec.RenameViewAction(1, 2, 1, false, 2, "w")))
          .isEqualTo("view: version");
    }
  }

  /**
   * Bug 144 (unknown inline codec admitted): a CreateTableInline, or an UpdateTableInline with full
   * metadata, in a codec this reader does not know, and no delta, was admitted. Replay keeps a
   * table's metadata as the bytes its record sent until a load decodes them, so the table landed
   * and no load here could read it, where a reader knowing the codec would have. A tag past a byte
   * was cut to one: 257 read as the structural codec. Replay now fails the read on a tag it does
   * not know, in a record (naming it) or in a checkpoint's inline table. Found reviewing the
   * manual's CreateTableInline page.
   */
  @Nested
  class InlineMetadataInACodecTheReaderDoesNotKnow {
    // db (namespace 1) at version 2, holding inline table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .inlineTbl(1, 1, "t", 3, CatalogTestSupport.newInlineTable("s3://bucket/db/t"),
            CatalogTestSupport.inlineTableCodec(), "s3://bucket/db/t/metadata/")
        .build();

    @Test
    void aCreate() {
      unreadable(file, intentionOf(new ProtoCodec.CreateTableInlineAction(-1, 1, true, 0, "u",
          CatalogTestSupport.newInlineTable("s3://bucket/db/u"), (byte) 7, null)));
    }

    @Test
    void aFullUpdate() {
      unreadable(file, intentionOf(ProtoCodec.UpdateTableInlineAction.full(
          1, 3, CatalogTestSupport.newInlineTable("s3://bucket/db/t"), (byte) 7)));
    }

    @Test
    void aTagPastAByte() throws java.io.IOException {
      // a CreateTableInline whose codec is 257, a byte's 1 (structural) past 256
      ByteArrayOutputStream body = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeVarint(body, 1, -1);
      org.intentlog.wire.ProtoWire.writeVarint(body, 3, 1);
      org.intentlog.wire.ProtoWire.writeVarint(body, 9, 0);
      org.intentlog.wire.ProtoWire.writeString(body, 5, "u");
      org.intentlog.wire.ProtoWire.writeBytes(body, 6,
          CatalogTestSupport.newInlineTable("s3://bucket/db/u"));
      org.intentlog.wire.ProtoWire.writeVarint(body, 7, 257);
      unreadable(file, intentionOf(10, body.toByteArray()));
    }

    @Test
    void aCheckpointsInlineTable() {
      byte[] unknown = TestProtoActions.catalog()
          .ns(1, 0, "db", 2)
          .inlineTbl(1, 1, "t", 3, CatalogTestSupport.newInlineTable("s3://bucket/db/t"),
              (byte) 7, "s3://bucket/db/t/metadata/")
          .build();
      assertThatThrownBy(() -> CatalogTestSupport.replay(unknown))
          .hasStackTraceContaining("inline table: inline metadata in codec 7");
    }
  }

  /**
   * Bug 145 (unknown action passed): an action of a type this reader does not know decoded as an
   * UnknownAction, which verified and applied nothing, so the rest of its record applied without
   * it; an engine that knows the type would apply it, or reject the record, and the two would part.
   * Replay now fails the read on it, naming the record. Found reviewing the manual's record pages.
   */
  @Nested
  class AnActionOfATypeTheReaderDoesNotKnow {
    // db (namespace 1) at version 2
    private final byte[] file = TestProtoActions.catalog().ns(1, 0, "db", 2).build();

    @Test
    void alone() throws java.io.IOException {
      unreadable(file, intentionOf(99, new byte[] {8, 1}));
    }

    @Test
    void besideOnesItKnows() throws java.io.IOException {
      ByteArrayOutputStream known = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeVarint(known, 1, 1);
      org.intentlog.wire.ProtoWire.writeVarint(known, 2, 2);
      org.intentlog.wire.ProtoWire.writeString(known, 3, "k");
      org.intentlog.wire.ProtoWire.writeString(known, 4, "v");
      ByteArrayOutputStream both = new ByteArrayOutputStream();
      both.write(intentionOf(3, known.toByteArray())); // a SetNamespaceProperty of db
      both.write(intentionOf(99, new byte[] {8, 1}));
      unreadable(file, both.toByteArray());
    }
  }

  /**
   * Bug 146 (malformed view metadata rejected): a CreateView or UpdateView with no metadata, or
   * with inline metadata in a codec other than the JSON one, was rejected as {@code view:
   * malformed metadata}. No writer sends one, and a reader that knew another view codec would
   * apply the record: its state would then hold the view's name, its namespace's version and the
   * view's version where this one's did not. A codec past a byte was cut to one, so 256 read as
   * the JSON codec. Replay now fails the read on any of these, in a record (naming it) or in a
   * checkpoint's view. Found reviewing the manual's view pages.
   */
  @Nested
  class ViewMetadataNoWriterSends {
    // db (namespace 1) at version 2, holding view v (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .view(1, 1, "v", 3, TestViewActions.pointer("s3://bucket/v/v3.metadata.json"))
        .build();

    private final byte[] json = new byte[] {0x1f, (byte) 0x8b};

    @Test
    void inAnotherCodec() {
      CatalogState.ViewMetadataRef structural =
          CatalogState.ViewMetadataRef.inline(json, InlineMetadataCodecs.TAG_STRUCTURAL);
      unreadable(file, intentionOf(new ProtoCodec.CreateViewAction(-1, 1, true, 0, "w", structural)));
      unreadable(file, intentionOf(new ProtoCodec.UpdateViewAction(1, 3, structural)));
      CatalogState.ViewMetadataRef unknown = CatalogState.ViewMetadataRef.inline(json, (byte) 7);
      unreadable(file, intentionOf(new ProtoCodec.UpdateViewAction(1, 3, unknown)));
    }

    @Test
    void none() throws java.io.IOException {
      // an UpdateView of view 1 at version 3, and nothing more
      ByteArrayOutputStream body = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeVarint(body, 1, 1);
      org.intentlog.wire.ProtoWire.writeVarint(body, 2, 3);
      unreadable(file, intentionOf(15, body.toByteArray()));
    }

    @Test
    void aCodecPastAByte() throws java.io.IOException {
      // an UpdateView of view 1 at version 3, inline, in codec 256: a byte's 0 (JSON) past 255
      ByteArrayOutputStream body = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeVarint(body, 1, 1);
      org.intentlog.wire.ProtoWire.writeVarint(body, 2, 3);
      org.intentlog.wire.ProtoWire.writeBytes(body, 3, json);
      org.intentlog.wire.ProtoWire.writeVarint(body, 5, 256);
      unreadable(file, intentionOf(15, body.toByteArray()));
    }

    @Test
    void inACheckpoint() {
      byte[] structural = TestProtoActions.catalog()
          .ns(1, 0, "db", 2)
          .view(1, 1, "v", 3,
              CatalogState.ViewMetadataRef.inline(json, InlineMetadataCodecs.TAG_STRUCTURAL))
          .build();
      assertThatThrownBy(() -> CatalogTestSupport.replay(structural))
          .hasStackTraceContaining("which a view does not take");
    }
  }

  /**
   * Bug 147 (empty update rejected): an UpdateTableInline with neither a delta nor full metadata
   * was rejected as {@code update: no payload}. No writer sends one, and a newer writer's payload
   * in a field this reader does not know decodes as none, which a reader knowing the field would
   * apply. Replay now fails the read on it, naming the record. Found reviewing the manual's record
   * pages.
   */
  @Nested
  class AnUpdateWithNoPayload {
    // db (namespace 1) at version 2, holding inline table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .inlineTbl(1, 1, "t", 3, CatalogTestSupport.newInlineTable("s3://bucket/db/t"),
            CatalogTestSupport.inlineTableCodec(), "s3://bucket/db/t/metadata/")
        .build();

    @Test
    void none() {
      unreadable(file, intentionOf(new ProtoCodec.UpdateTableInlineAction(1, 3, null, null,
          InlineMetadataCodecs.TAG_JSON_GZIP)));
    }

    @Test
    void aPayloadInAFieldTheReaderDoesNotKnow() throws java.io.IOException {
      // an UpdateTableInline of table 1 at version 3, its payload in field 99
      ByteArrayOutputStream body = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeVarint(body, 1, 1);
      org.intentlog.wire.ProtoWire.writeVarint(body, 2, 3);
      org.intentlog.wire.ProtoWire.writeBytes(body, 99, new byte[] {0x0a, 0x00});
      unreadable(file, intentionOf(9, body.toByteArray()));
    }
  }

  /**
   * Bug 148 (malformed intention rejected): a record that failed a check against itself was
   * rejected ({@code intention: ...}): a create naming a concrete id (the root's included), a
   * late-bound id referenced before its create or defined twice, an action on what another of its
   * actions drops; and a drop of the root ({@code namespace: the root}). No writer sends one, and
   * a later writer could give one a meaning (a create that restores an id, say), so a reader that
   * rejected it would part from one that applied it. Replay now fails the read on each, naming the
   * record. Found reviewing the manual's record pages.
   */
  @Nested
  class ARecordThatFailsAgainstItself {
    // db (namespace 1) at version 2, holding table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .tbl(1, 1, "t", 3, "s3://bucket/db/t/v3.metadata.json")
        .build();

    private byte[] record(ProtoCodec.Action... actions) {
      return ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(actions)));
    }

    @Test
    void aCreateOfAConcreteId() {
      unreadable(file, record(new ProtoCodec.CreateNamespaceAction(2, 0, 0, "x")));
      unreadable(file, record(new ProtoCodec.CreateNamespaceAction(0, 0, 0, "x")));
      unreadable(file, record(new ProtoCodec.CreateTableAction(2, 1, 2, "u", "s3://b/u")));
    }

    @Test
    void aLateBoundIdBeforeItsCreateOrDefinedTwice() {
      unreadable(file, record(new ProtoCodec.CreateTableAction(-1, -1, -1, "u", "s3://b/u")));
      unreadable(file, record(
          new ProtoCodec.CreateTableAction(-1, 1, 2, "u", "s3://b/u"),
          new ProtoCodec.CreateTableAction(-1, 1, 2, "w", "s3://b/w")));
    }

    @Test
    void anActionOnWhatAnotherDrops() {
      unreadable(file, record(TestProtoActions.dropTbl(1, 3),
          TestProtoActions.updateTbl(1, 3, "s3://bucket/db/t/v4.metadata.json")));
    }

    @Test
    void aDropOfTheRoot() {
      unreadable(file, record(TestProtoActions.dropNs(0, 1)));
    }
  }

  /**
   * Bug 149 (malformed catalog settings rejected): a SetConflictEncoding whose configuration is
   * not one of its encoding's (a kind it buckets with no buckets, more than 4,096, a hash for an
   * encoding that buckets nothing) was rejected as {@code encoding: malformed}, and a
   * SetSnapshotPaging with a block of 0 or less or a window below 0 as {@code paging: malformed}.
   * No writer sends one, and a later build could take one (more buckets, say): a reader that
   * rejected it would judge every table update otherwise than that build. Replay now fails the
   * read on either, naming the record; a checkpoint's settings are checked alike. Found reviewing
   * the manual's SetConflictEncoding and SetSnapshotPaging pages.
   */
  @Nested
  class CatalogSettingsNoWriterSends {
    private final byte[] empty = TestProtoActions.catalog().ns(1, 0, "db", 2).build();

    @Test
    void anEncodingConfiguration() {
      BucketHash murmur = BucketHash.MURMUR3_X86_32;
      for (ConflictEncodings.Config bad : List.of(
          new ConflictEncodings.Config(ConcernVectorEncoding.NAME, murmur, 0, 0),
          new ConflictEncodings.Config(ConcernVectorEncoding.NAME, murmur, 4097, 0),
          new ConflictEncodings.Config(LamportEncoding.NAME, murmur, 0, 0))) {
        unreadable(empty, intentionOf(new ProtoCodec.SetConflictEncodingAction(bad)));
      }
    }

    @Test
    void paging() {
      unreadable(empty, intentionOf(new ProtoCodec.SetSnapshotPagingAction(0, 8)));
      unreadable(empty, intentionOf(new ProtoCodec.SetSnapshotPagingAction(4, -1)));
    }

    @Test
    void pagingInACheckpoint() {
      // a block above 0, which the encoder writes, with a window below 0
      CatalogState.Builder builder = CatalogState.builder();
      builder.setSnapshotPaging(4, -8);
      byte[] file = CatalogTestSupport.encodeFullFile(builder.build());
      assertThatThrownBy(() -> CatalogTestSupport.replay(file))
          .hasStackTraceContaining("checkpoint paging: block 4, window -8");
    }

    @Test
    void anEncodingInACheckpoint() {
      // The encoder refuses a configuration not of its encoding, so the test writes one itself:
      // concern-vector's ref buckets at the most it takes, 4,096, then made 4,097
      CatalogState.Builder builder = CatalogState.builder();
      builder.setConflictEncoding(new ConflictEncodings.Config(ConcernVectorEncoding.NAME,
          BucketHash.MURMUR3_X86_32, ConflictEncodings.MAX_BUCKETS, 0));
      byte[] payload = CatalogStateMachine.INSTANCE.encodeCheckpoint(builder.build());
      byte[] most = {0x18, (byte) 0x80, 0x20}; // ref_buckets = 4096
      int at = -1;
      for (int i = 0; i + most.length <= payload.length; i++) {
        if (Arrays.equals(payload, i, i + most.length, most, 0, most.length)) {
          assertThat(at).as("one ref_buckets field").isEqualTo(-1);
          at = i;
        }
      }
      assertThat(at).isNotNegative();
      payload[at + 1] = (byte) 0x81; // 4097
      byte[] file = AtomicFileLog.encode(CatalogTestSupport.FILE_INCARNATION,
          LogEnvelope.encodeCheckpoint(
              CatalogTestSupport.LOG_ID, CommittedSet.EMPTY.bytes(), payload),
          List.of());
      assertThatThrownBy(() -> CatalogTestSupport.replay(file))
          .hasStackTraceContaining("checkpoint encoding: concern-vector")
          .hasStackTraceContaining("4097 ref buckets");
    }
  }

  /**
   * Bug 150 (non-v7 record id rejected): a record whose id is not a UUIDv7 was rejected ({@code
   * log: not a UUIDv7 record}). No writer sends one, and the committed set cannot hold one (its
   * encoding drops the version bits): a reader that gave one a meaning would part from one that
   * rejected it. Replay now fails the read on it, naming the record; an operator may skip it by
   * its id. Found reviewing the manual's record pages.
   */
  @Nested
  class ARecordWhoseIdIsNotAUuidV7 {
    @Test
    void failsTheRead() {
      org.intentlog.LogView view =
          AtomicFileLog.decode(TestProtoActions.catalog().ns(1, 0, "db", 2).build());
      List<byte[]> records = new ArrayList<>(view.records());
      java.util.UUID v4 = java.util.UUID.randomUUID();
      records.add(ProtoCodec.encodeTransaction(
          new ProtoCodec.Transaction(v4, List.of(TestProtoActions.setNsProp(1, "k", "v")))));
      byte[] checkpoint = view.checkpoint().orElseThrow();

      assertThatThrownBy(() -> CatalogTestSupport.replay(AtomicFileLog.encode(checkpoint, records)))
          .isInstanceOfSatisfying(org.intentlog.UnreadableRecordException.class,
              e -> assertThat(e.recordId()).isEqualTo(v4));
      org.intentlog.Replay.Result<CatalogState.Builder> skipped = org.intentlog.Replay.replay(
          CatalogStateMachine.forCatalog(false, java.util.Set.of(v4)), checkpoint, records, v4);
      assertThat(skipped.rejection()).isEqualTo(org.intentlog.Replay.SKIPPED);
    }
  }

  /**
   * Bug 151 (head-only pointer update rejected): a head-only full UpdateTableInline of a table that
   * is not inline was rejected ({@code full: head only on a pointer table}). A full update applies
   * only on the version its writer read, so its writer read a pointer table and sent only the
   * head, which no writer does, and CatalogMutation staged one if asked. Replay now fails the read
   * on it, naming the record, and CatalogMutation refuses to stage it. Found reviewing the
   * manual's UpdateTableInline page.
   */
  @Nested
  class AHeadOnlyUpdateOfAPointerTable {
    // db (namespace 1) at version 2, holding pointer table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .tbl(1, 1, "t", 3, "s3://bucket/db/t/v3.metadata.json")
        .build();

    @Test
    void failsTheRead() {
      unreadable(file, intentionOf(new ProtoCodec.UpdateTableInlineAction(1, 3, null,
          CatalogTestSupport.newInlineTable("s3://bucket/db/t"), InlineMetadataCodecs.TAG_JSON_GZIP,
          null, false, true, new long[0])));
    }
  }

  /**
   * Bug 152 (unknown footprint kinds degraded): a snapshot's footprint of a kind this reader did
   * not know (UNSPECIFIED included) read as none, and a check of an unknown kind made its footprint
   * OPAQUE. Each judges the record more coarsely than a reader that knows the kind, which may
   * merge a record this one rejects, and the two would part. No writer sends either; replay now
   * fails the read on them, naming the record. Found reviewing the manual's conflict pages.
   */
  @Nested
  class AFootprintOfAKindTheReaderDoesNotKnow {
    // db (namespace 1) at version 2, holding inline table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .inlineTbl(1, 1, "t", 3, CatalogTestSupport.newInlineTable("s3://bucket/db/t"),
            CatalogTestSupport.inlineTableCodec(), "s3://bucket/db/t/metadata/")
        .build();

    /** A delta that adds a snapshot whose footprint is {@code footprint}, {@code from} made {@code to}. */
    private byte[] patched(Footprint footprint, byte[] from, byte[] to) {
      byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(new InlineDeltaCodec.AddSnapshotUpdate(
          7L, "", Map.of("operation", "overwrite"), 0L, 0, 1L, 6L, null, null, footprint)), 0L,
          TestInlineDelta.baseMetadata());
      int at = -1;
      for (int i = 0; i + from.length <= bytes.length; i++) {
        if (java.util.Arrays.equals(bytes, i, i + from.length, from, 0, from.length)) {
          assertThat(at).as("one footprint").isEqualTo(-1);
          at = i;
        }
      }
      assertThat(at).as("the footprint's bytes").isNotNegative();
      System.arraycopy(to, 0, bytes, at, to.length);
      return bytes;
    }

    private void unknown(byte[] delta, String why) {
      assertThatThrownBy(() -> InlineDeltaCodec.decodeDelta(delta))
          .isInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasMessageContaining(why);
      unreadable(file, intentionOf(ProtoCodec.UpdateTableInlineAction.delta(1, 3, delta)));
    }

    @Test
    void aFootprintKind() {
      // the snapshot's footprint (field 10): BLIND, kind 1, made 7 and then UNSPECIFIED, 0
      byte[] blind = {0x52, 0x02, 0x08, 0x01};
      unknown(patched(Footprint.BLIND, blind, new byte[] {0x52, 0x02, 0x08, 0x07}), "kind 7");
      unknown(patched(Footprint.BLIND, blind, new byte[] {0x52, 0x02, 0x08, 0x00}), "kind 0");
    }

    @Test
    void aCheckKind() {
      // VALIDATED (3) with one check, NO_DATA_ADDED (1) of every file, made kind 9
      Footprint validated = Footprint.validated(List.of(new Footprint.Check(
          org.apache.iceberg.CommitFootprint.Check.Kind.NO_DATA_ADDED, Footprint.Scope.EVERYTHING)));
      byte[] from = {0x52, 0x06, 0x08, 0x03, 0x12, 0x02, 0x08, 0x01};
      byte[] to = {0x52, 0x06, 0x08, 0x03, 0x12, 0x02, 0x08, 0x09};
      unknown(patched(validated, from, to), "a check of kind 9");
    }
  }

  /**
   * Bug 153 (unknown table update passed): a TableMetadataUpdate of a type this reader does not
   * know decoded as an update that changes nothing, so the rest of its delta applied without it; a
   * reader that knows the type would apply it, and the two would part. No writer sends one. Replay
   * now fails the read on it, naming the record. Found writing the manual's message pages.
   */
  @Nested
  class ATableUpdateOfATypeTheReaderDoesNotKnow {
    // db (namespace 1) at version 2, holding inline table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .inlineTbl(1, 1, "t", 3, CatalogTestSupport.newInlineTable("s3://bucket/db/t"),
            CatalogTestSupport.inlineTableCodec(), "s3://bucket/db/t/metadata/")
        .build();

    /** A TableMetadataUpdate (a delta's field 1) whose one field, 99, is empty. */
    private final byte[] unknown = {0x0a, 0x03, (byte) 0x9a, 0x06, 0x00};

    private byte[] update(byte[] delta) {
      return intentionOf(new ProtoCodec.UpdateTableInlineAction(1, 3, delta, null,
          InlineMetadataCodecs.TAG_JSON_GZIP));
    }

    @Test
    void alone() throws java.io.IOException {
      ByteArrayOutputStream delta = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeVarint64(delta, 2, 1_767_225_600_000L); // last_updated_ms
      delta.write(unknown);
      unreadable(file, update(delta.toByteArray()));
    }

    @Test
    void besideOnesItKnows() throws java.io.IOException {
      ByteArrayOutputStream delta = new ByteArrayOutputStream();
      delta.write(CatalogTestSupport.propertyDelta("k", "v", 1_767_225_600_000L));
      delta.write(unknown);
      unreadable(file, update(delta.toByteArray()));
    }
  }

  /**
   * Bug 189 (reused schema id regenerates): an inline table forgot the highest schema and spec ids
   * it had assigned once an expiry with cleanExpiredMetadata removed the highest of them, and its
   * next schema or spec took the removed one's id; inline manifest content, which names its
   * header's schema by id, then regenerated from the other schema. Iceberg recorded no last
   * assigned id; the fork's TableMetadata keeps one (lastSchemaId, lastSpecId; C43), and an inline
   * table now carries it through replay and loads. A record that numbers a new schema or spec at or
   * below the counter, or lowers it, is one no writer sends: replay fails the read on it, naming the
   * record. Found by soak p62-s-2's contract job (a replace back to the table's first schema).
   */
  @Nested
  class AnIdAnExpiryRemoved {
    private static final String LOCATION = "s3://bucket/db/t";
    private final Schema first =
        new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private final Schema second = new Schema(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.optional(2, "x", Types.IntegerType.get()));
    private final Schema third = new Schema(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.optional(3, "y", Types.IntegerType.get()));
    private final org.apache.iceberg.TableMetadata created =
        org.apache.iceberg.TableMetadata.newTableMetadata(
            first, org.apache.iceberg.PartitionSpec.unpartitioned(), LOCATION, Map.of());

    /** Schema 1 and spec 1 added, then removed: schemas and specs {0}, both counters at 1. */
    private org.apache.iceberg.TableMetadata removed() {
      org.apache.iceberg.TableMetadata.Builder builder =
          org.apache.iceberg.TableMetadata.buildFrom(created)
              .addSchema(second)
              .addPartitionSpec(
                  org.apache.iceberg.PartitionSpec.builderFor(first).bucket("id", 4).build());
      new org.apache.iceberg.MetadataUpdate.RemoveSchemas(Set.of(1)).applyTo(builder);
      new org.apache.iceberg.MetadataUpdate.RemovePartitionSpecs(Set.of(1)).applyTo(builder);
      org.apache.iceberg.TableMetadata table = builder.build();
      assertThat(table.schemasById()).containsOnlyKeys(0);
      assertThat(table.specsById()).containsOnlyKeys(0);
      assertThat(table.lastSchemaId()).isEqualTo(1);
      assertThat(table.lastSpecId()).isEqualTo(1);
      return table;
    }

    /** The catalog with db (namespace 1) at version 2 holding inline table t (1), at version 3. */
    private byte[] holding(org.apache.iceberg.TableMetadata table) {
      return TestProtoActions.catalog()
          .ns(1, 0, "db", 2)
          .inlineTbl(1, 1, "t", 3, InlineMetadataCodecs.STRUCTURAL.encode(table),
              CatalogTestSupport.inlineTableCodec(), LOCATION + "/metadata/")
          .build();
    }

    private byte[] delta(InlineDeltaCodec.DeltaUpdate... updates) {
      // after the table's last update, whose version replay logs
      long at = System.currentTimeMillis() + 3_600_000L;
      return intentionOf(ProtoCodec.UpdateTableInlineAction.delta(
          1, 3, InlineDeltaCodec.encodeDelta(List.of(updates), at)));
    }

    private byte[] fullHead(byte[] head, byte codec) {
      return intentionOf(new ProtoCodec.UpdateTableInlineAction(
          1, 3, null, head, codec, null, false, true, new long[0]));
    }

    private byte[] fullHead(org.apache.iceberg.TableMetadata head) {
      return fullHead(InlineMetadataCodecs.STRUCTURAL.encode(head),
          CatalogTestSupport.inlineTableCodec());
    }

    private InlineDeltaCodec.AddSchemaUpdate addSchema(int schemaId, Schema schema) {
      return new InlineDeltaCodec.AddSchemaUpdate(schemaId, schema.highestFieldId(),
          org.apache.iceberg.SchemaParser.toJson(schema).getBytes(
              java.nio.charset.StandardCharsets.UTF_8));
    }

    private InlineDeltaCodec.AddPartitionSpecUpdate addSpec(int specId) {
      org.apache.iceberg.PartitionSpec spec =
          org.apache.iceberg.PartitionSpec.builderFor(first).truncate("id", 10).build();
      return new InlineDeltaCodec.AddPartitionSpecUpdate(specId, 1000,
          org.apache.iceberg.PartitionSpecParser.toJson(spec).getBytes(
              java.nio.charset.StandardCharsets.UTF_8));
    }

    /** The read of {@code file} with {@code intention}'s record fails, saying {@code why}. */
    private void refused(byte[] file, byte[] intention, String why) {
      unreadable(file, intention);
      org.intentlog.LogView view = AtomicFileLog.decode(file);
      List<byte[]> records = new ArrayList<>(view.records());
      records.add(org.intentlog.wire.LogEnvelope.encodeRecord(UuidV7.newUuidV7(), intention));
      assertThatThrownBy(() -> CatalogTestSupport.replay(
              AtomicFileLog.encode(view.checkpoint().orElseThrow(), records)))
          .hasStackTraceContaining(why);
    }

    /** Table t after {@code intention}'s record lands on {@code file}, which it applies to. */
    private org.apache.iceberg.TableMetadata applied(byte[] file, byte[] intention) {
      org.intentlog.LogView view = AtomicFileLog.decode(file);
      List<byte[]> records = new ArrayList<>(view.records());
      java.util.UUID id = UuidV7.newUuidV7();
      records.add(org.intentlog.wire.LogEnvelope.encodeRecord(id, intention));
      Replay.Result<CatalogState.Builder> result = Replay.replay(
          CatalogStateMachine.forCatalog(false, Set.of()), view.checkpoint().orElseThrow(),
          records, id);
      assertThat(result.outcome()).as("the record").isEqualTo(Replay.Outcome.APPLIED);
      return result.builder().build().inlineTable(1).fields().toMetadata(LOCATION);
    }

    /**
     * Through Iceberg's API, in every mode: once an expiry removes the table's highest schema and
     * spec, the next schema and spec take ids past them, in the writer's table and in a reader's.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(LocalCatalogMode.class)
    void namesNoLaterSchemaOrSpec(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, WAREHOUSE, "c", Map.of());
      TableIdentifier id = TableIdentifier.of("db", "t");
      catalog.createNamespace(id.namespace());
      Table table = catalog.createTable(id, SCHEMA);
      // schema 1 and spec 1, each left for the one before
      table.updateSchema().addColumn("x", Types.IntegerType.get()).commit();
      table.newFastAppend().appendFile(file("a")).commit();
      table.updateSchema().deleteColumn("x").commit();
      table.updateSpec().addField("data").commit();
      table.updateSpec().removeField("data").commit();
      table.newFastAppend().appendFile(file("b")).commit();
      table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1)
          .cleanExpiredMetadata(true).commit();
      assertThat(table.schemas()).as("schemas after the expiry").containsOnlyKeys(0);
      assertThat(table.specs()).as("specs after the expiry").containsOnlyKeys(0);

      table.updateSchema().addColumn("y", Types.StringType.get()).commit();
      table.updateSpec().addField("y").commit();

      for (Table read : List.of(table, mode.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id))) {
        org.apache.iceberg.TableMetadata metadata =
            ((org.apache.iceberg.HasTableOperations) read).operations().current();
        assertThat(metadata.schemasById()).as("schemas").containsOnlyKeys(0, 2);
        assertThat(metadata.currentSchemaId()).isEqualTo(2);
        assertThat(metadata.lastSchemaId()).isEqualTo(2);
        assertThat(metadata.specsById()).as("specs").containsOnlyKeys(0, 2);
        assertThat(metadata.defaultSpecId()).isEqualTo(2);
        assertThat(metadata.lastSpecId()).isEqualTo(2);
      }
    }

    @Test
    void aDeltaNumberingANewSchemaAtOrBelowTheCounterFailsTheRead() {
      byte[] file = holding(removed());
      refused(file, delta(addSchema(1, third)), "schema 1, at or below the table's last schema id 1");
      refused(file, delta(addSchema(0, third)), "schema 0, at or below the table's last schema id 1");
    }

    @Test
    void aDeltaNumberingANewSpecAtOrBelowTheCounterFailsTheRead() {
      refused(holding(removed()), delta(addSpec(1)),
          "spec 1, at or below the table's last spec id 1");
    }

    @Test
    void aFullUpdateReusingAnIdFailsTheRead() {
      // schema 1 again, with other columns: the head's own counter is its highest, 1
      org.apache.iceberg.TableMetadata reused =
          org.apache.iceberg.TableMetadata.buildFrom(created).addSchema(third).build();
      assertThat(reused.schemasById()).containsOnlyKeys(0, 1);
      assertThat(reused.lastSchemaId()).isEqualTo(1);
      refused(holding(removed()), fullHead(reused),
          "schema 1, at or below the table's last schema id 1");
    }

    @Test
    void aFullUpdateLoweringACounterFailsTheRead() {
      // the head without the counters: a writer that keeps none
      refused(holding(removed()), fullHead(created), "lowers the table's last schema id 1 to 0");
      org.apache.iceberg.TableMetadata.Builder builder =
          org.apache.iceberg.TableMetadata.buildFrom(created).addSchema(second);
      new org.apache.iceberg.MetadataUpdate.RemoveSchemas(Set.of(1)).applyTo(builder);
      refused(holding(removed()), fullHead(builder.build()),
          "lowers the table's last spec id 1 to 0");
    }

    /** A head whose counter is below its highest id: the parser refuses it. */
    @Test
    void aHeadWhoseCounterIsBelowItsHighestIdFailsTheRead() throws IOException {
      org.apache.iceberg.TableMetadata two =
          org.apache.iceberg.TableMetadata.buildFrom(created).addSchema(second).build();
      com.fasterxml.jackson.databind.node.ObjectNode json =
          (com.fasterxml.jackson.databind.node.ObjectNode)
              org.apache.iceberg.util.JsonUtil.mapper()
                  .readTree(org.apache.iceberg.TableMetadataParser.toJson(two));
      json.put("last-schema-id", 0);
      ByteArrayOutputStream gz = new ByteArrayOutputStream();
      try (java.util.zip.GZIPOutputStream out = new java.util.zip.GZIPOutputStream(gz)) {
        out.write(json.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }
      refused(holding(created), fullHead(gz.toByteArray(), InlineMetadataCodecs.TAG_JSON_GZIP),
          "Invalid last schema id: 0 < 1 (highest schema id)");
    }

    /** New ids past the counters apply, and advance them. */
    @Test
    void newIdsPastTheCountersApply() {
      org.apache.iceberg.TableMetadata after =
          applied(holding(removed()), delta(addSchema(2, third), addSpec(2)));
      assertThat(after.schemasById()).containsOnlyKeys(0, 2);
      assertThat(after.lastSchemaId()).isEqualTo(2);
      assertThat(after.specsById()).containsOnlyKeys(0, 2);
      assertThat(after.lastSpecId()).isEqualTo(2);
    }
  }

  /**
   * Bug 154 (unresolved delta on base rejected): a table's delta that names, on the version its
   * writer read, what the table lacks there (manifests by name under another prefix than the
   * table's, the parent whose summary entries a snapshot takes, a manifest of its parent's list by
   * an index past the list's end) was rejected ({@code unresolved: ...}). Sealing keeps a table's
   * version, so the table there is as its writer read it, and a writer names only what it read: no
   * writer sends such a delta, and a reader that rejected it could part from one that gave it a
   * meaning. Replay now fails the read on it. Past its base, the same names are a merge the delta
   * cannot make ({@code merge: ...}). Found writing the manual's message pages.
   */
  @Nested
  class ADeltaNamingWhatItsBaseLacks {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final TableIdentifier id = TableIdentifier.of("db", "t");

    /** The catalog file before an update, and the update. */
    private record Commit(byte[] before, ProtoCodec.UpdateTableInlineAction update) {}

    /**
     * Makes inline-ML table db.t, runs {@code setup} on it, then {@code last}: the file before
     * {@code last}'s commit, and its record's update.
     */
    private Commit commit(
        java.util.function.Consumer<Table> setup, java.util.function.Consumer<Table> last) {
      LogCatalog catalog = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
      catalog.createNamespace(id.namespace());
      Table table = catalog.createTable(id, SCHEMA);
      setup.accept(table);
      byte[] before = io.bytes(CATALOG);
      last.accept(table);
      List<ProtoCodec.Transaction> records = CatalogTestSupport.decodeRecords(io.bytes(CATALOG));
      List<ProtoCodec.Action> actions = records.get(records.size() - 1).actions();
      assertThat(actions).singleElement().isInstanceOf(ProtoCodec.UpdateTableInlineAction.class);
      ProtoCodec.UpdateTableInlineAction update = (ProtoCodec.UpdateTableInlineAction) actions.get(0);
      assertThat(update.deltaBytes).as("a delta").isNotNull();
      return new Commit(before, update);
    }

    /** An intention of {@code update} with the bytes {@code from} of its delta made {@code to}. */
    private byte[] patched(ProtoCodec.UpdateTableInlineAction update, byte[] from, byte[] to) {
      byte[] delta = update.deltaBytes.clone();
      int at = -1;
      for (int i = 0; i + from.length <= delta.length; i++) {
        if (Arrays.equals(delta, i, i + from.length, from, 0, from.length)) {
          assertThat(at).as("one place in the delta holds the bytes").isEqualTo(-1);
          at = i;
        }
      }
      assertThat(at).as("the delta holds the bytes").isNotEqualTo(-1);
      System.arraycopy(to, 0, delta, at, to.length);
      return intentionOf(ProtoCodec.UpdateTableInlineAction.delta(update.id, update.version, delta));
    }

    /**
     * The read of {@code before} with a record of {@code intention} fails, naming the record
     * ({@link TestCatalogRegressions#unreadable}), and says why.
     */
    private void unreadable(byte[] before, byte[] intention, String why) {
      TestCatalogRegressions.unreadable(before, intention);
      org.intentlog.LogView view = AtomicFileLog.decode(before);
      List<byte[]> records = new ArrayList<>(view.records());
      records.add(org.intentlog.wire.LogEnvelope.encodeRecord(UuidV7.newUuidV7(), intention));
      byte[] file = AtomicFileLog.encode(view.checkpoint().orElseThrow(), records);
      assertThatThrownBy(() -> CatalogTestSupport.replay(file)).hasStackTraceContaining(why);
    }

    private byte[] fixed(int tag, long value, int bytes) {
      byte[] out = new byte[1 + bytes];
      out[0] = (byte) tag;
      for (int i = 0; i < bytes; i++) {
        out[1 + i] = (byte) (value >>> (8 * i));
      }
      return out;
    }

    private void append(Table table, String name) {
      table.newFastAppend()
          .appendFile(file(name))
          .set("app-id", "application-0001-of-a-long-running-engine")
          .commit();
    }

    @Test
    void itsManifestsNamedUnderAnotherPrefix() {
      Commit commit = commit(t -> append(t, "a"), t -> append(t, "b"));
      InlineDeltaCodec.DecodedDelta delta = InlineDeltaCodec.decodeDelta(commit.update().deltaBytes);
      assertThat(delta.manifestPrefixDigest).as("it names its manifests by name").isNotNull();
      int digest = delta.manifestPrefixDigest;
      // manifest_prefix_digest, field 5, fixed32
      unreadable(commit.before(),
          patched(commit.update(), fixed(0x2d, digest, 4), fixed(0x2d, digest ^ 1, 4)),
          "its manifests' names are under another prefix than the table's");
    }

    @Test
    void theParentWhoseSummaryEntriesItTakesGone() {
      Commit commit = commit(t -> append(t, "a"), t -> append(t, "b"));
      InlineDeltaCodec.AddSnapshotUpdate add = InlineDeltaCodec.decodeDelta(
              commit.update().deltaBytes).updates.stream()
          .filter(InlineDeltaCodec.AddSnapshotUpdate.class::isInstance)
          .map(InlineDeltaCodec.AddSnapshotUpdate.class::cast)
          .findFirst().orElseThrow();
      assertThat(add.inheritsParentExtra).as("it takes its parent's extra entries").isTrue();
      long parent = add.parentSnapshotId;
      // parent_snapshot_id, field 7, fixed64
      unreadable(commit.before(),
          patched(commit.update(), fixed(0x39, parent, 8), fixed(0x39, parent ^ 1, 8)),
          "the parent whose summary entries its snapshot takes is gone");
    }

    @Test
    void aManifestOfItsParentsListByAnIndexPastItsEnd() {
      Commit commit = commit(
          t -> {
            append(t, "a");
            append(t, "b");
          },
          t -> t.newDelete().deleteFile(file("a")).commit());
      InlineDeltaCodec.RemoveManifestUpdate remove = InlineDeltaCodec.decodeDelta(
              commit.update().deltaBytes).updates.stream()
          .filter(InlineDeltaCodec.RemoveManifestUpdate.class::isInstance)
          .map(InlineDeltaCodec.RemoveManifestUpdate.class::cast)
          .findFirst().orElseThrow();
      assertThat(remove.parentIndices).as("it removes by index").isNotNull().hasSize(1);
      assertThat(remove.parentIndices[0]).isLessThan(0x7f);
      // parent_indices, field 3, packed: one index, made 127
      unreadable(commit.before(), patched(commit.update(),
          new byte[] {0x1a, 0x01, (byte) remove.parentIndices[0]},
          new byte[] {0x1a, 0x01, 0x7f}),
          "the parent's list whose manifests it removes by index is gone");
    }
  }

  /**
   * Bug 155 (version ahead rejected): a record gives what its writer read of each entry it names,
   * a version, or a namespace's removals for a create by name, and replay rejected one past the
   * entry's where the record lands, as it rejects one behind. Both only rise, and a writer reads
   * them from a state the log held before its record, so no writer sends one ahead; a reader that
   * rejected it could part from one that gave it a meaning, and a rejected record is not
   * committed, so a later copy of it could apply once the entry caught up. Replay now fails the
   * read on it, naming the record. Found reviewing the manual's checkpoint pages.
   */
  @Nested
  class AReadAheadOfTheState {
    // db (namespace 1) at version 2 with removals 0 and its properties at version 2, holding table
    // t (1) at version 3, inline table i (2) at version 3 and view v (1) at version 1
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2, 2)
        .prop(1, "k", "v")
        .tbl(1, 1, "t", 3, "s3://bucket/t/v3.metadata.json")
        .inlineTbl(2, 1, "i", 3, CatalogTestSupport.newInlineTable("s3://bucket/db/i"),
            CatalogTestSupport.inlineTableCodec(), "s3://bucket/db/i/metadata/")
        .view(1, 1, "v", 1, TestViewActions.pointer("s3://bucket/v/v1.metadata.json"))
        .build();

    @Test
    void aNamespacesVersion() {
      undefined(file, new ProtoCodec.DropNamespaceAction(1, 3));
      undefined(file, new ProtoCodec.SetNamespacePropertyAction(1, 3, "k", "w"));
      undefined(file, new ProtoCodec.RemoveNamespacePropertyAction(1, 3, "k"));
      undefined(file, new ProtoCodec.CreateNamespaceAction(-1, 1, false, 3, "x"));
      undefined(file, new ProtoCodec.CreateTableAction(-1, 1, false, 3, "u", "s3://bucket/u/m.json"));
      undefined(file, new ProtoCodec.RenameTableAction(1, 3, 1, false, 3, "u"));
    }

    @Test
    void aNamespacesRemovals() {
      undefined(file, new ProtoCodec.CreateNamespaceAction(-1, 1, true, 1, "x"));
      undefined(file, new ProtoCodec.CreateTableAction(-1, 1, true, 1, "u", "s3://bucket/u/m.json"));
      undefined(file, new ProtoCodec.RenameViewAction(1, 1, 1, true, 1, "w"));
    }

    @Test
    void aTablesVersion() {
      undefined(file, new ProtoCodec.DropTableAction(1, 4));
      undefined(file, new ProtoCodec.RenameTableAction(1, 4, 1, false, 2, "u"));
      undefined(file, new ProtoCodec.UpdateTableLocationAction(1, 4, "s3://bucket/t/v4.metadata.json"));
      undefined(file, new ProtoCodec.ReadTableAction(1, 4));
      undefined(file, new ProtoCodec.ReadTableAction(1, 4, List.of("main")));
      undefined(file, ProtoCodec.UpdateTableInlineAction.delta(
          2, 4, CatalogTestSupport.propertyDelta("k", "v", 1L)));
    }

    @Test
    void aViewsVersion() {
      undefined(file, new ProtoCodec.DropViewAction(1, 2));
      undefined(file, new ProtoCodec.UpdateViewAction(
          1, 2, TestViewActions.pointer("s3://bucket/v/v2.metadata.json")));
      undefined(file, new ProtoCodec.RenameViewAction(1, 2, 1, false, 2, "w"));
    }

    /** A table's reads and updates one version ahead, under every encoding. */
    @Test
    void aTablesVersionUnderEveryEncoding() {
      TableIdentifier ident = TableIdentifier.of(Namespace.of("db"), "t");
      for (String encoding : List.of(LamportEncoding.NAME, LamportMinusPropertiesEncoding.NAME,
          ConcernVectorEncoding.NAME, BlindAppendEncoding.NAME, PartitionVectorEncoding.NAME,
          ManifestWindowEncoding.NAME)) {
        CasFileIO io = new CasFileIO();
        FileIOCatalog c = catalog(io, 100, Map.of(
            LogCatalogProperties.CONFLICT_ENCODING, encoding, "fileio.catalog.inline", "true"));
        c.createNamespace(ident.namespace());
        c.createTable(ident, SCHEMA).newFastAppend().appendFile(file("a")).commit();
        CatalogState state = CatalogTestSupport.log(io, "mem:///wh/catalog").read().state();
        int id = state.tableId(ident);
        int ahead = state.tableVersion(id) + 1;
        for (ProtoCodec.Action action : List.of(
            new ProtoCodec.ReadTableAction(id, ahead, List.of("main")),
            new ProtoCodec.ReadTableAction(id, ahead),
            new ProtoCodec.UpdateTableLocationAction(id, ahead, "mem:///wh/db/t/x.metadata.json"),
            ProtoCodec.UpdateTableInlineAction.delta(
                id, ahead, CatalogTestSupport.propertyDelta("k", "v", 1L)))) {
          assertThatThrownBy(() -> action.verify(state.toBuilder())).as(encoding + " " + action)
              .isInstanceOf(ProtoCodec.UndefinedValueException.class);
          assertThatThrownBy(() -> action.explain(state.toBuilder())).as(encoding + " " + action)
              .isInstanceOf(ProtoCodec.UndefinedValueException.class);
        }
      }
    }
  }

  /**
   * Bug 156 (malformed checkpoint accepted): a checkpoint's rows are what a compactor wrote, each
   * kind by id, a namespace after its parent, every name once in its namespace. Reading one, the
   * codec checked only that a table's namespace existed: two tables (or a table and a view) of
   * one name decoded, the name finding one of them; rows of one id overwrote each other; a
   * property of a namespace that was not there was kept; a missing root row left the builder's;
   * an id past its counter moved the counter; and a namespace parent cycle recursed until the
   * stack overflowed. No writer writes any of these, and a reader that made something of one
   * could part from one that made another. The read now fails on each, checked as the rows come,
   * with no second walk of them. Found writing the manual's checkpoint pages.
   */
  @Nested
  class ACheckpointNoWriterWrites {
    // db (namespace 1) at version 2, zz (2) with property k; tables t (1) and u (2) and view v (1)
    // in db
    private final byte[] state = ProtoCodec.encodeCheckpointState(
        CatalogTestSupport.decodeFullFile(TestProtoActions.catalog()
            .ns(1, 0, "db", 2).ns(2, 0, "zz", 1)
            .tbl(1, 1, "t", 1, "s3://b/t/m.json").tbl(2, 1, "u", 1, "s3://b/u/m.json")
            .prop(2, "k", "v")
            .view(1, 1, "v", 1, TestViewActions.pointer("s3://b/views/m.json"))
            .build()));

    private byte[] patched(byte[] bytes, byte[] from, byte[] to) {
      int at = -1;
      for (int i = 0; i + from.length <= bytes.length; i++) {
        if (Arrays.equals(bytes, i, i + from.length, from, 0, from.length)) {
          assertThat(at).as("one place holds the bytes").isEqualTo(-1);
          at = i;
        }
      }
      assertThat(at).as("the bytes are there").isNotEqualTo(-1);
      byte[] out = new byte[bytes.length - from.length + to.length];
      System.arraycopy(bytes, 0, out, 0, at);
      System.arraycopy(to, 0, out, at, to.length);
      System.arraycopy(bytes, at + from.length, out, at + to.length, bytes.length - at - from.length);
      return out;
    }

    private CatalogState decode(byte[] bytes) {
      CatalogState.Builder builder = CatalogState.builder();
      ProtoCodec.decodeCheckpointState(bytes, builder);
      return builder.build();
    }

    private void malformed(byte[] bytes) {
      assertThatThrownBy(() -> decode(bytes))
          .isInstanceOf(ProtoCodec.UndefinedValueException.class);
    }

    private static byte[] bytes(int... values) {
      byte[] out = new byte[values.length];
      for (int i = 0; i < values.length; i++) {
        out[i] = (byte) values[i];
      }
      return out;
    }

    @Test
    void asWritten() {
      CatalogState decoded = decode(state);
      assertThat(decoded.tableById()).containsOnlyKeys(1, 2);
      assertThat(ProtoCodec.encodeCheckpointState(decoded)).isEqualTo(state);
    }

    @Test
    void twoTablesOfOneName() {
      // u's name (field 4) made t
      malformed(patched(state, bytes(0x22, 0x01, 'u'), bytes(0x22, 0x01, 't')));
    }

    @Test
    void aTableAndAViewOfOneName() {
      malformed(patched(state, bytes(0x22, 0x01, 'v'), bytes(0x22, 0x01, 't')));
    }

    @Test
    void twoNamespacesOfOneId() {
      malformed(patched(state, bytes(0x08, 0x02, 0x10, 0x01, 0x18, 0x00, 0x22, 0x02, 'z', 'z'),
          bytes(0x08, 0x01, 0x10, 0x01, 0x18, 0x00, 0x22, 0x02, 'z', 'z')));
    }

    @Test
    void twoNamespacesOfOneNameUnderOneParent() {
      malformed(patched(state, bytes(0x22, 0x02, 'z', 'z'), bytes(0x22, 0x02, 'd', 'b')));
    }

    @Test
    void aPropertyOfANamespaceThatIsNotThere() {
      malformed(patched(state, bytes(0x08, 0x02, 0x12, 0x01, 'k'), bytes(0x08, 0x03, 0x12, 0x01, 'k')));
    }

    @Test
    void aNamespaceBeforeItsParent() {
      // db's parent made zz, which comes after it
      malformed(patched(state, bytes(0x08, 0x01, 0x10, 0x02, 0x18, 0x00, 0x22, 0x02, 'd', 'b'),
          bytes(0x08, 0x01, 0x10, 0x02, 0x18, 0x02, 0x22, 0x02, 'd', 'b')));
    }

    @Test
    void aNamespaceParentCycle() {
      byte[] cycle = patched(state, bytes(0x08, 0x01, 0x10, 0x02, 0x18, 0x00, 0x22, 0x02, 'd', 'b'),
          bytes(0x08, 0x01, 0x10, 0x02, 0x18, 0x02, 0x22, 0x02, 'd', 'b'));
      malformed(patched(cycle, bytes(0x08, 0x02, 0x10, 0x01, 0x18, 0x00, 0x22, 0x02, 'z', 'z'),
          bytes(0x08, 0x02, 0x10, 0x01, 0x18, 0x01, 0x22, 0x02, 'z', 'z')));
    }

    @Test
    void noRootRow() {
      // the root's row: id 0, version 0, parent 0, an empty name
      malformed(patched(state, bytes(0x52, 0x08, 0x08, 0x00, 0x10, 0x00, 0x18, 0x00, 0x22, 0x00),
          new byte[0]));
    }

    @Test
    void anIdPastItsCounter() {
      // next_table_id 3 made 2, below table u's id
      malformed(patched(state, bytes(0x10, 0x03, 0x18, 0x03), bytes(0x10, 0x03, 0x18, 0x02)));
    }

    @Test
    void aTableBothPointerAndInline() {
      byte[] both = ProtoCodec.encodeCheckpointState(
          CatalogTestSupport.decodeFullFile(TestProtoActions.catalog()
              .ns(1, 0, "db", 2)
              .tbl(1, 1, "t", 1, "s3://b/t/m.json")
              .inlineTbl(2, 1, "i", 3, CatalogTestSupport.newInlineTable("s3://b/db/i"),
                  CatalogTestSupport.inlineTableCodec(), "s3://b/db/i/metadata/")
              .build()));
      // the inline table's id made 1
      malformed(patched(both, bytes(0x08, 0x02, 0x10, 0x03, 0x18, 0x01, 0x22, 0x01, 'i'),
          bytes(0x08, 0x01, 0x10, 0x03, 0x18, 0x01, 0x22, 0x01, 'i')));
    }
  }

  /**
   * Bug 157 (GC record id ignored): a record that carries an intention carries its id, and one
   * that carries a GC of the committed set (AdvanceHorizon) or a PageOut carries none (log.proto).
   * The envelope's decoder failed a segmented log's entry that carried an id, but took a GC or a
   * PageOut with one and dropped the id. No writer sends one, and a reader that made something of
   * the id (an intention it dedups, say) could part from one that dropped it. The read now fails
   * on it. Found writing the manual's log pages.
   */
  @Nested
  class ARuntimeRecordWithAnId {
    private final byte[] file = TestProtoActions.catalog().ns(1, 0, "db", 2).build();

    /** {@code body}, a LogRecord without an id, with one before it. */
    private byte[] withId(byte[] body) throws java.io.IOException {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      org.intentlog.wire.ProtoWire.writeLengthDelimited(
          out, 1, org.intentlog.wire.ProtoWire.uuidToBytes(UuidV7.newUuidV7()));
      out.write(body);
      return out.toByteArray();
    }

    private void unreadable(byte[] record) {
      org.intentlog.LogView view = AtomicFileLog.decode(file);
      List<byte[]> records = new ArrayList<>(view.records());
      records.add(record);
      byte[] patched = AtomicFileLog.encode(view.checkpoint().orElseThrow(), records);
      assertThatThrownBy(() -> CatalogTestSupport.replay(patched))
          .hasStackTraceContaining("carries an id");
    }

    @Test
    void aGcRecord() throws java.io.IOException {
      unreadable(withId(org.intentlog.wire.LogEnvelope.encodeAdvanceHorizon(1L)));
    }

    @Test
    void aPageOutRecord() throws java.io.IOException {
      unreadable(withId(org.intentlog.wire.LogEnvelope.encodePageOut(
          new org.intentlog.wire.PageOut(0, 1_767_225_600_000L, 1, new byte[16]))));
    }
  }

  /** The inline-ML modes and encodings of Bug 175's trace. */
  static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
      unseenDeleteWriters() {
    List<org.junit.jupiter.params.provider.Arguments> cases = new ArrayList<>();
    for (LocalCatalogMode mode : List.of(LocalCatalogMode.MEMLOG_ML, LocalCatalogMode.APPEND_ML,
        LocalCatalogMode.COMPACT_ML, LocalCatalogMode.KAFLOG_ML)) {
      for (String encoding : LocalCatalogMode.ENCODINGS) {
        cases.add(org.junit.jupiter.params.provider.Arguments.of(mode, encoding));
      }
    }
    return cases.stream();
  }

  /**
   * Bug 175 (delete of unseen file merged): a delete by name (a path, or a data file) whose base
   * lacks the file it names deletes nothing for it, where Iceberg's retry, on a table that has the
   * file, deletes it. Its producer's footprint was validated with no checks (only a delete by
   * filter or a dropped partition checks anything), so partition-vector and manifest-window
   * admitted it on a table that had gained the file since, with no effect: an acknowledged delete
   * that left the file. Its producer now says it is opaque, and it lands only where its branch has
   * not moved. Round p59-r0 (faultA2.4, faultA1.1, faultB2.4): w0 appended f1, so its table's
   * operations held v1; w1 appended f2; w0's delete of f2, its first attempt staged on v1
   * (fileio.catalog.commit.refresh never), landed on v2 with no effect. A refresh does not close
   * it: the append may land between the delete's refresh and its write.
   */
  @Nested
  class ADeleteOfAFileItsTableLacks {
    private final TableIdentifier id = TableIdentifier.of("ns", "t");

    private Map<String, String> properties(String encoding, String refresh) {
      return Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding,
          LogCatalogProperties.COMMIT_REFRESH, refresh);
    }

    /** The trace of round p59-r0's faultA2.4: w0's first attempt stages on the table it holds. */
    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#unseenDeleteWriters")
    void stagedOnTheTableItsOperationsHold(LocalCatalogMode mode, String encoding) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog w0 = mode.catalog(io, WAREHOUSE, "c", properties(encoding, "never"));
      w0.createNamespace(id.namespace());
      Table t0 = w0.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION, "3").create();
      LogCatalog w1 = mode.catalog(io, WAREHOUSE, "c", properties(encoding, "never"));
      t0.newFastAppend().appendFile(dataFile("f1")).commit();
      w1.loadTable(id).newFastAppend().appendFile(dataFile("f2")).commit();

      t0.newDelete().deleteFile("mem:///data/f2.parquet").commit();

      assertThat(dataFiles(w1.loadTable(id))).containsExactly("mem:///data/f1.parquet");
    }

    /**
     * With every first attempt refreshed, an append landing between the delete's refresh and its
     * write: by path, by data file, and through an overwrite and a row delta, each alone and with
     * a file the delete found.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7})
    void racedBetweenItsRefreshAndItsWrite(int how) {
      for (String encoding : List.of(ManifestWindowEncoding.NAME, PartitionVectorEncoding.NAME)) {
        for (LocalCatalogMode mode : List.of(LocalCatalogMode.APPEND_ML, LocalCatalogMode.CAS_ML)) {
          InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
          LogCatalog w0 = mode.catalog(io, WAREHOUSE, "c", properties(encoding, "always"));
          w0.createNamespace(id.namespace());
          Table t0 = w0.createTable(id, SCHEMA);
          LogCatalog w1 = mode.catalog(io, WAREHOUSE, "c", properties(encoding, "always"));
          org.apache.iceberg.DataFile f1 = dataFile("f1");
          org.apache.iceberg.DataFile f2 = dataFile("f2");
          t0.newFastAppend().appendFile(f1).commit();
          boolean[] raced = {false};
          io.injectFaults((location, strategy) -> {
            if (!raced[0] && location.equals(CATALOG)) {
              raced[0] = true; // just before the delete's write, another writer appends f2
              w1.loadTable(id).newFastAppend().appendFile(f2).commit();
            }
            return Fault.NONE;
          });
          List<org.apache.iceberg.DataFile> named = how >= 4 ? List.of(f1, f2) : List.of(f2);
          try {
            switch (how % 4) {
              case 0:
                org.apache.iceberg.DeleteFiles byPath = t0.newDelete();
                named.forEach(file -> byPath.deleteFile(file.location()));
                byPath.commit();
                break;
              case 1:
                org.apache.iceberg.DeleteFiles byFile = t0.newDelete();
                named.forEach(byFile::deleteFile);
                byFile.commit();
                break;
              case 2:
                org.apache.iceberg.OverwriteFiles overwrite = t0.newOverwrite();
                named.forEach(overwrite::deleteFile);
                overwrite.commit();
                break;
              default:
                org.apache.iceberg.RowDelta delta = t0.newRowDelta();
                named.forEach(delta::removeRows);
                delta.commit();
            }
          } finally {
            io.injectFaults((location, strategy) -> Fault.NONE);
          }
          assertThat(raced[0]).isTrue();
          assertThat(dataFiles(w1.loadTable(id)))
              .as("%s, %s: delete %s", mode, encoding, how)
              .isEqualTo(how >= 4 ? List.of() : List.of("mem:///data/f1.parquet"));
        }
      }
    }

    /**
     * A file the delete found needs no witness: one another writer deleted since rewrote the
     * manifest the record removes, which a merge requires in its branch's head, so the record is
     * rejected and Iceberg's retry deletes nothing.
     */
    @Test
    void aFileItFoundThatAnotherWriterDeletedSince() {
      for (String encoding : List.of(ManifestWindowEncoding.NAME, PartitionVectorEncoding.NAME)) {
        InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
        LogCatalog w0 = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c",
            properties(encoding, "always"));
        w0.createNamespace(id.namespace());
        Table t0 = w0.createTable(id, SCHEMA);
        LogCatalog w1 = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c",
            properties(encoding, "always"));
        t0.newFastAppend().appendFile(dataFile("f1")).appendFile(dataFile("f2")).commit();
        boolean[] raced = {false};
        io.injectFaults((location, strategy) -> {
          if (!raced[0] && location.equals(CATALOG)) {
            raced[0] = true;
            w1.loadTable(id).newDelete().deleteFile("mem:///data/f1.parquet").commit();
          }
          return Fault.NONE;
        });
        try {
          t0.newDelete().deleteFile("mem:///data/f1.parquet").commit();
        } finally {
          io.injectFaults((location, strategy) -> Fault.NONE);
        }
        assertThat(raced[0]).isTrue();
        assertThat(w0.log().counts().conflictReasons().keySet())
            .as(encoding)
            .containsExactly("merge: a manifest it removes is not in its branch's head");
        assertThat(dataFiles(w1.loadTable(id))).containsExactly("mem:///data/f2.parquet");
      }
    }
  }

  /**
   * Bug 176 (txn id minted at first read): a commit mints its record's id after the floor of the
   * read it starts from, on its writer's clock, and a catalog transaction's commit starts from the
   * transaction's read (docs/CATALOG_TRANSACTIONS.md "One read"). Where another writer's clock led
   * the transaction's by more than the admission window, that writer's compactions paged the
   * committed set past the id, replay rejected the record wherever it landed, and the commit was
   * rejected beyond the floor (or, past a GC with a short retention, beyond the horizon): the
   * transaction failed, though no copy of its record applied (havoc round p59-r0, faultA1.2 and
   * faultB2.2, clocks off by 300 ms and an admission window or retention of 0). The catalog sends
   * the record again, as it is, under an id minted after the floor of the read that found it
   * passed.
   */
  @Nested
  class ARecordWhoseIdTheFloorPassed {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final long t0 = System.currentTimeMillis();
    private final java.util.concurrent.atomic.AtomicLong aheadClock =
        new java.util.concurrent.atomic.AtomicLong(t0 + 1_000L);
    private final Namespace ns = Namespace.of("ns");
    // where the leading writer commits, apart from what the transaction changes
    private final Namespace other = Namespace.of("other");

    /** The transaction's writer, whose clock stays at t0. */
    private LogCatalog slow(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c", Map.of(), () -> t0);
    }

    /**
     * A writer whose clock leads, with {@code extra} its committed set's settings, compacting
     * after every commit on one object.
     */
    private LogCatalog ahead(LocalCatalogMode mode, Map<String, String> extra) {
      Map<String, String> properties = new HashMap<>(extra);
      properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1");
      return mode.catalog(io, "mem:///warehouse", "c", properties, aheadClock::get);
    }

    /** Commits 20 times, a millisecond apart, then once more at {@code compactAt}, and compacts. */
    private void commitsAndCompacts(LogCatalog writer, long compactAt) {
      for (int i = 0; i < 20; i++) {
        aheadClock.incrementAndGet();
        writer.setProperties(other, Map.of("i", String.valueOf(i)));
      }
      aheadClock.set(compactAt);
      writer.setProperties(other, Map.of("i", "last"));
      try {
        writer.log().compact();
      } catch (UnsupportedOperationException e) {
        // one object: its commit compacted it
      }
    }

    private void commitsAfterItsIdIsPassed(LocalCatalogMode mode, Map<String, String> settings,
        long lead, java.util.function.ToLongFunction<Replica<CatalogState>> mark) {
      LogCatalog ahead = ahead(mode, settings);
      ahead.createNamespace(ns);
      ahead.createNamespace(other);
      LogCatalog slow = slow(mode);
      CatalogTransaction txn = slow.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      ((org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog())
          .setProperties(ns, Map.of("k", "v"));
      // Later on the leading writer's clock, its commits and compaction pass every id the
      // transaction's writer mints at t0
      commitsAndCompacts(ahead, t0 + lead);
      assertThat(mark.applyAsLong(ahead.log().read())).isGreaterThanOrEqualTo(t0);

      txn.commitTransaction();

      assertThat(slow.log().counts().renewed()).isEqualTo(1);
      LogCatalog reader = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      assertThat(reader.loadNamespaceMetadata(ns)).containsEntry("k", "v");
      assertThat(reader.loadNamespaceMetadata(other)).containsEntry("i", "last");
    }

    /**
     * The leading writer, ten minutes ahead, pages every block of the committed set older than its
     * admission window, five minutes (inside its retention, so the horizon stays behind t0).
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND", "CAS", "MEMLOG", "AZLOG", "KAFLOG"})
    void aTransactionWhoseReadIsOlderThanTheAdmissionWindowCommits(LocalCatalogMode mode) {
      commitsAfterItsIdIsPassed(mode,
          Map.of(LogCatalogProperties.COMMITTED_ADMISSION_MS, "300000",
              LogCatalogProperties.COMMITTED_PAGE_THRESHOLD, "0"),
          600_000L, read -> read.committed().floor());
    }

    /**
     * The leading writer keeps no committed id older than its own clock. On the logs whose appends
     * say where they landed: on one object, a conditional write that lost may be a transport retry
     * of one that landed, and once the horizon passed its id, nothing says whether it did, so the
     * commit's outcome is unknown (LOG.md "The commit loop").
     */
    @ParameterizedTest
    @EnumSource(names = {"MEMLOG", "AZLOG", "KAFLOG"})
    void aTransactionWhoseIdAGcPassedCommits(LocalCatalogMode mode) {
      commitsAfterItsIdIsPassed(mode,
          Map.of(LogCatalogProperties.COMMITTED_RETENTION_MS, "0"),
          3_600_000L, read -> read.committed().horizon());
    }
  }

  /**
   * A namespace's children and properties versioned apart (havoc round p59-r0: faultB1.1,
   * faultB1.2, faultA2.1-A2.3, faultA2.5). A catalog transaction staged a property change of a
   * namespace on its read, another writer created a table in the namespace, and the transaction's
   * record was rejected where it landed ({@code namespace: version}): the namespace had one
   * version, which every create, drop or rename in it moved, and every property change too, and a
   * property change read it. A record is staged on the versions its writer read and judged by
   * them where it lands, never restaged (docs/CATALOG_TRANSACTIONS.md "One read"), so the
   * rejection was sound but spurious. A namespace now keeps the version of its children (which
   * creates, drops and renames move, and which its drop and a binding by version read) and the
   * version of its properties (which property changes move, and a versioned one reads alone; one
   * by key reads nothing but that the namespace exists: docs/SPEC.md "Property Changes"), as a
   * table's concerns are stamped apart.
   */
  @Nested
  class APropertyChangeOfANamespaceAnotherWriterCreatesIn {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t2 = TableIdentifier.of(ns, "t2");

    private LogCatalog writer(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c", Map.of());
    }

    private org.apache.iceberg.catalog.SupportsNamespaces namespaces(CatalogTransaction txn) {
      return (org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog();
    }

    /**
     * faultB1.2's trace: w0 begins (SNAPSHOT) and stages the removal of fz.k1 from ns; w1 creates
     * ns.t2; w0's commit lands.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG", "KAFLOG"})
    void aTransactionsPropertyRemovalCommitsPastATableCreatedSinceItsRead(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns, Map.of("fz.k1", "v0"));
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      namespaces(txn).removeProperties(ns, Set.of("fz.k1"));
      w1.createTable(t2, SCHEMA);

      txn.commitTransaction();

      LogCatalog reader = writer(mode);
      assertThat(reader.loadNamespaceMetadata(ns)).doesNotContainKey("fz.k1");
      assertThat(reader.tableExists(t2)).isTrue();
    }

    /** As faultA2.1: a table's append and a property set, past a table created since the read. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "AZLOG"})
    void aTransactionsAppendAndPropertySetCommitPastATableCreatedSinceItsRead(
        LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns);
      TableIdentifier t1 = TableIdentifier.of(ns, "t1");
      w0.createTable(t1, SCHEMA);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(t1).newFastAppend().appendFile(
          org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
              .withPath("mem:///data/f1.parquet").withFileSizeInBytes(1).withRecordCount(1)
              .build()).commit();
      namespaces(txn).setProperties(ns, Map.of("fz.k2", "v1"));
      w1.createTable(t2, SCHEMA);

      txn.commitTransaction();

      LogCatalog reader = writer(mode);
      assertThat(reader.loadNamespaceMetadata(ns)).containsEntry("fz.k2", "v1");
      assertThat(reader.loadTable(t1).currentSnapshot()).isNotNull();
    }

    /**
     * A property change another writer made since the read rejects the transaction's versioned
     * record (the namespace's properties version), which a property change, a write that reads
     * nothing, takes at its commit: it is staged again on the read it was rejected on, and lands
     * there (Bug 177's second case).
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG", "KAFLOG"})
    void aTransactionsPropertyChangeConflictsWithAnotherPropertyChange(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns, Map.of("fz.k1", "v0"));
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      namespaces(txn).removeProperties(ns, Set.of("fz.k1"));
      w1.setProperties(ns, Map.of("fz.k2", "v1"));

      txn.commitTransaction();

      assertThat(w0.log().counts().conflictReasons()).containsOnlyKeys("namespace: properties");
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      assertThat(writer(mode).loadNamespaceMetadata(ns))
          .doesNotContainKey("fz.k1").containsEntry("fz.k2", "v1");
    }

    /**
     * Bug 200 (restaged txn files kept): what a transaction's rejected record wrote ahead (here
     * the metadata file of a pointer table's update), staged again on the read it was rejected on,
     * is deleted once the record staged again has been sent, whatever its outcome: the rejected
     * record never applies (S2). Before, it was deleted only where the outcome was known, and kept
     * where the record staged again ended unknown.
     */
    @Test
    void aTransactionStagedAgainWhoseOutcomeIsUnknownDeletesWhatItsRejectedRecordWrote()
        throws InterruptedException {
      LogCatalog w0 = writer(LocalCatalogMode.APPEND);
      LogCatalog w1 = writer(LocalCatalogMode.APPEND);
      w0.createNamespace(ns, Map.of("fz.k1", "v0"));
      TableIdentifier t1 = TableIdentifier.of(ns, "t1");
      Table table = w0.createTable(t1, SCHEMA);
      Set<String> before = metadataDirectory(io, table.location());
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(t1).updateProperties().set("k", "v").commit();
      namespaces(txn).removeProperties(ns, Set.of("fz.k1"));
      w1.setProperties(ns, Map.of("fz.k2", "v1"));

      // the first record is rejected; the one staged again lands, but its writer cannot read the
      // catalog back to learn so
      String catalog = "mem:///warehouse/catalog-c";
      boolean[] lost = {false};
      io.injectFaults((location, strategy) -> {
        if (!location.equals(catalog) || lost[0] || w0.log().counts().restaged() < 1) {
          return InMemoryAtomicFileIO.Fault.NONE;
        }
        lost[0] = true;
        return InMemoryAtomicFileIO.Fault.LANDED_AS_CONFLICT;
      });
      io.injectReadFaults(location -> lost[0] && location.equals(catalog)
          ? InMemoryAtomicFileIO.ReadFault.FAIL : InMemoryAtomicFileIO.ReadFault.NONE);
      try {
        assertThatThrownBy(txn::commitTransaction).isInstanceOf(CommitStateUnknownException.class);
      } finally {
        io.injectFaults((location, strategy) -> InMemoryAtomicFileIO.Fault.NONE);
        io.injectReadFaults(location -> InMemoryAtomicFileIO.ReadFault.NONE);
      }
      assertThat(w0.awaitCleanup(30_000)).isTrue();

      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      Table read = writer(LocalCatalogMode.APPEND).loadTable(t1);
      assertThat(read.properties()).containsEntry("k", "v");
      Set<String> left = new HashSet<>(metadataDirectory(io, table.location()));
      left.removeAll(before);
      assertThat(left).as("the metadata file the record staged again wrote, which landed")
          .containsExactly(((org.apache.iceberg.HasTableOperations) read).operations().current()
              .metadataFileLocation());
    }

    /**
     * A property change another writer made since the read, of another key, leaves the
     * transaction's record by key alone: it lands, staged once, where it was staged (docs/SPEC.md
     * "Property Changes").
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG", "KAFLOG"})
    void aTransactionsPropertyChangeByKeyLandsPastAnotherPropertyChange(LocalCatalogMode mode) {
      LogCatalog w0 = mode.catalog(io, "mem:///warehouse", "c",
          Map.of(LogCatalogProperties.PROPERTY_MERGE, "true"));
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns, Map.of("fz.k1", "v0"));
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      namespaces(txn).removeProperties(ns, Set.of("fz.k1"));
      w1.setProperties(ns, Map.of("fz.k2", "v1"));

      txn.commitTransaction();

      assertThat(w0.log().counts().conflictReasons()).isEmpty();
      assertThat(w0.log().counts().restaged()).isEqualTo(0);
      assertThat(writer(mode).loadNamespaceMetadata(ns))
          .doesNotContainKey("fz.k1").containsEntry("fz.k2", "v1");
    }

    /**
     * A transaction's drop of the namespace, which reads its children's version, is rejected past
     * a table created and dropped since the read (and lands staged again on the read it was
     * rejected on, the namespace empty there), and lands past a property change.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "MEMLOG", "AZLOG"})
    void aTransactionsNamespaceDropReadsItsChildrenAlone(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns);
      CatalogTransaction raced = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      namespaces(raced).dropNamespace(ns);
      w1.createTable(t2, SCHEMA);
      w1.dropTable(t2);
      raced.commitTransaction();
      assertThat(w0.log().counts().conflictReasons()).containsOnlyKeys("namespace: version");
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      assertThat(writer(mode).namespaceExists(ns)).isFalse();

      w0.createNamespace(ns);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      namespaces(txn).dropNamespace(ns);
      w1.setProperties(ns, Map.of("fz.k1", "v0"));
      txn.commitTransaction();
      assertThat(w0.log().counts().conflictReasons()).containsOnlyKeys("namespace: version");
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      assertThat(writer(mode).namespaceExists(ns)).isFalse();
    }
  }

  /**
   * Bug 177 (txn rename refused on stale newest), from havoc round p59-r0's faultB2.1: a catalog
   * transaction's commit stages on the newest read its catalog has (docs/CATALOG_TRANSACTIONS.md
   * "One read"), which another operation of the same catalog may have taken after the
   * transaction's read, and which may be older than the catalog: there, a view the catalog's own
   * later rename put at the name the transaction renames a table to, which another writer dropped
   * since. The commit refused the rename there (AlreadyExistsException), though the transaction
   * asks the catalog again before any refusal of its own. It now stages again on a fresh read, and
   * refuses only if that refuses too.
   */
  @Nested
  class ATransactionRenameIntoANameItsCatalogLastSawTaken {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t0 = TableIdentifier.of(ns, "t0");
    private final TableIdentifier t1 = TableIdentifier.of(ns, "t1");
    private final TableIdentifier t2 = TableIdentifier.of(ns, "t2");
    private final TableIdentifier v0 = TableIdentifier.of(ns, "v0");

    private LogCatalog writer(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c", Map.of());
    }

    /**
     * faultB2.1's trace: w0 begins and stages ns.t1's rename to ns.t2 and a property of ns.t0; w0
     * renames view ns.v0 to ns.t2; w1 drops view ns.t2; w0's commit finds ns.t2 free.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG_TM", "KAFLOG"})
    void commitsWhereTheNameIsFree(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns);
      w0.createTable(t0, SCHEMA);
      w0.createTable(t1, SCHEMA).newFastAppend().appendFile(dataFile("f0")).commit();
      w0.buildView(v0).withSchema(SCHEMA).withDefaultNamespace(ns)
          .withQuery("spark", "select 'seed'").create();

      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(t1, t2);
      txn.asCatalog().loadTable(t0).updateProperties().set("fz.k2", "v2").commit();
      w0.renameView(v0, t2);
      w1.dropView(t2);

      txn.commitTransaction();

      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = writer(mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(t0, t2);
      assertThat(reader.listViews(ns)).isEmpty();
      assertThat(dataFiles(reader.loadTable(t2))).containsExactly("mem:///data/f0.parquet");
      assertThat(reader.loadTable(t0).properties()).containsEntry("fz.k2", "v2");
    }

    /**
     * Staged again on the fresh read, a table update stays bound to the transaction's read: one
     * whose table another writer changed since fails, as it would have staged on the newest read:
     * a pointer table's, and an inline table's versioned change of its properties. (One by key
     * lands where it lands: {@link #anInlineTablesPropertyChangeLandsPastAnotherWritersSince}.)
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "APPEND_TM", "MEMLOG", "AZLOG_TM"})
    void aTableUpdateStaysBoundToTheTransactionsRead(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns);
      w0.createTable(t0, SCHEMA);
      w0.createTable(t1, SCHEMA);
      w0.buildView(v0).withSchema(SCHEMA).withDefaultNamespace(ns)
          .withQuery("spark", "select 'seed'").create();

      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(t1, t2);
      txn.asCatalog().loadTable(t0).updateProperties().set("fz.k2", "txn").commit();
      w0.renameView(v0, t2);
      w1.dropView(t2);
      w1.loadTable(t0).updateProperties().set("fz.k3", "w1").commit();

      // A pinned update fails as the commit stages it there; an inline table's delta is sent, and
      // judged where it lands (a property another writer set since)
      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageMatching("(?s).*(table ns.t0 changed since the transaction read it"
              + "|\\(concern: properties\\)).*");
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = writer(mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(t0, t1);
      assertThat(reader.loadTable(t0).properties()).doesNotContainKey("fz.k2");
    }

    /**
     * An inline table's delta is sent, and judged where it lands: a change of its properties alone
     * by key lands past another writer's property set since (docs/SPEC.md "Property Changes").
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "AZLOG_TM", "MEMLOG_ML"})
    void anInlineTablesPropertyChangeLandsPastAnotherWritersSince(LocalCatalogMode mode) {
      LogCatalog w0 = mode.catalog(io, "mem:///warehouse", "c",
          Map.of(LogCatalogProperties.PROPERTY_MERGE, "true"));
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns);
      w0.createTable(t0, SCHEMA);
      w0.createTable(t1, SCHEMA);
      w0.buildView(v0).withSchema(SCHEMA).withDefaultNamespace(ns)
          .withQuery("spark", "select 'seed'").create();

      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(t1, t2);
      txn.asCatalog().loadTable(t0).updateProperties().set("fz.k2", "txn").commit();
      w0.renameView(v0, t2);
      w1.dropView(t2);
      w1.loadTable(t0).updateProperties().set("fz.k3", "w1").commit();

      txn.commitTransaction();

      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = writer(mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(t0, t2);
      assertThat(reader.loadTable(t0).properties())
          .containsEntry("fz.k2", "txn").containsEntry("fz.k3", "w1");
    }

    /** A name the catalog holds as it commits is refused on the fresh read too. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "MEMLOG"})
    void isRefusedWhereTheNameIsTakenStill(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns);
      w0.createTable(t1, SCHEMA);
      w0.buildView(v0).withSchema(SCHEMA).withDefaultNamespace(ns)
          .withQuery("spark", "select 'seed'").create();

      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(t1, t2);
      w0.renameView(v0, t2);
      w1.dropView(t2);
      w1.createTable(t2, SCHEMA);

      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessageContaining("Table already exists: ns.t2");
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      assertThat(writer(mode).tableExists(t1)).isTrue();
    }
  }

  /**
   * A catalog transaction's writes that read nothing (drops, renames, namespace drops and property
   * changes, the names it binds) take effect at the commit, bound to the versions of the read it
   * stages on, its catalog's newest, which may be older than the catalog. A record rejected only
   * on their conditions is staged once more, on the read it was rejected on, and sent under a new
   * id (LogCatalog.commitTransactionOn): without, the same drop landed past an append its own
   * catalog made, which the newest read held, and failed past another writer's. A record that
   * fails a table update's or a read's condition is a conflict, as is one that loses again.
   */
  @Nested
  class ATransactionRejectedOnItsBlindWrites {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");
    private final TableIdentifier u = TableIdentifier.of(ns, "u");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    private LogCatalog setUp(LocalCatalogMode mode) {
      LogCatalog w0 = catalog(io, mode);
      w0.createNamespace(ns);
      w0.createTable(t, SCHEMA);
      w0.createTable(u, SCHEMA);
      return w0;
    }

    private void append(LogCatalog writer, TableIdentifier table, String file) {
      writer.loadTable(table).newFastAppend().appendFile(dataFile(file)).commit();
    }

    /**
     * Runs {@code race} just before each write of catalog "c"'s log that no run of it makes: its
     * object, its shared log, or its segments on Append Blobs.
     */
    private void beforeEachWrite(LocalCatalogMode mode, Runnable race) {
      boolean[] racing = {false};
      Runnable next = () -> {
        if (!racing[0]) {
          racing[0] = true;
          try {
            race.run();
          } finally {
            racing[0] = false;
          }
        }
      };
      if (mode.sharedLog) {
        LocalCatalogMode.sharedLog(io, CATALOG).intercept(new InMemorySharedLog.Interceptor() {
          @Override
          public InMemorySharedLog.WriteFault beforeWrite(
              InMemorySharedLog.Request request, byte[] payload) {
            if (request == InMemorySharedLog.Request.APPEND) {
              next.run();
            }
            return InMemorySharedLog.WriteFault.NONE;
          }
        });
      } else if (mode.azureLog) {
        LocalCatalogMode.azureStore(io, CATALOG).intercept((op, name) -> {
          if (op == org.intentlog.azure.InMemoryAppendBlobStore.Op.APPEND) {
            next.run();
          }
          return org.intentlog.azure.InMemoryAppendBlobStore.Fault.NONE;
        });
      } else {
        io.injectFaults((location, strategy) -> {
          if (location.equals(CATALOG)) {
            next.run();
          }
          return Fault.NONE;
        });
      }
    }

    private String dropAfterAnAppendBy(LocalCatalogMode mode, boolean ownCatalog) {
      InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();
      LogCatalog w0 = mode.catalog(store, WAREHOUSE, "c", Map.of());
      LogCatalog w1 = mode.catalog(store, WAREHOUSE, "c", Map.of());
      w0.createNamespace(ns);
      w0.createTable(t, SCHEMA);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      assertThat(txn.asCatalog().dropTable(t, false)).isTrue();
      append(ownCatalog ? w0 : w1, t, "f1");
      txn.commitTransaction();
      assertThat(mode.catalog(store, WAREHOUSE, "c", Map.of()).tableExists(t)).isFalse();
      return "restaged " + w0.log().counts().restaged();
    }

    /**
     * The same drop, of a table appended to since the transaction's read, lands whichever catalog
     * made the append: its own, which the newest read holds (staged once), or another writer's,
     * which it lacks (staged again on the read it was rejected on).
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG_TM", "KAFLOG"})
    void aDropLandsWhicheverCatalogMadeTheAppend(LocalCatalogMode mode) {
      assertThat(dropAfterAnAppendBy(mode, true)).as("its own catalog").isEqualTo("restaged 0");
      assertThat(dropAfterAnAppendBy(mode, false)).as("another writer").isEqualTo("restaged 1");
    }

    /** A rename, and a namespace's property change, past another writer's change of each. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG_TM", "KAFLOG"})
    void aRenameAndAPropertyChangeLandPastAnotherWritersChanges(LocalCatalogMode mode) {
      LogCatalog w0 = setUp(mode);
      LogCatalog w1 = catalog(io, mode);
      TableIdentifier v = TableIdentifier.of(ns, "v");
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().renameTable(t, v);
      ((org.apache.iceberg.catalog.SupportsNamespaces) txn.asCatalog())
          .setProperties(ns, Map.of("k", "txn"));
      append(w1, t, "f1");
      w1.setProperties(ns, Map.of("k", "w1", "k2", "w1"));

      txn.commitTransaction();

      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listTables(ns)).containsExactlyInAnyOrder(u, v);
      assertThat(dataFiles(reader.loadTable(v))).containsExactly("mem:///data/f1.parquet");
      assertThat(reader.loadNamespaceMetadata(ns)).containsEntry("k", "txn").containsEntry("k2", "w1");
    }

    /**
     * A purge staged again purges the version it was staged on with its history, and a drop that
     * keeps an inline table's files writes that version to its metadata directory: the version the
     * rejected record wrote is deleted once the record staged again landed.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "APPEND_ML", "CAS_TM", "MEMLOG_ML", "AZLOG_TM"})
    void aDropStagedAgainDropsTheVersionItWasStagedOn(LocalCatalogMode mode) {
      LogCatalog w0 = setUp(mode);
      LogCatalog w1 = catalog(io, mode);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(t, true)).isTrue();
      assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      append(w1, t, "f1");
      append(w1, u, "f2");
      String appendedList = w1.loadTable(t).currentSnapshot().manifestListLocation();
      List<String> appendedManifests = new ArrayList<>();
      w1.loadTable(t).currentSnapshot().allManifests(w1.loadTable(t).io())
          .forEach(m -> appendedManifests.add(m.path()));

      txn.commitTransaction();

      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = catalog(io, mode);
      assertThat(reader.listTables(ns)).isEmpty();
      // the purge deleted the appended snapshot's files, which only the version it restaged on has
      for (String manifest : appendedManifests) {
        assertThat(io.newInputFile(manifest).exists()).as(manifest).isFalse();
      }
      if (appendedList != null && !appendedList.startsWith("inline://")) {
        assertThat(io.newInputFile(appendedList).exists()).as(appendedList).isFalse();
      }
      // u's drop wrote the version with f2, and the one it wrote first is gone
      List<String> written = new ArrayList<>();
      io.listPrefix(WAREHOUSE).forEach(f -> {
        if (f.location().contains("/" + u.name() + "/metadata/")
            && f.location().endsWith(".metadata.json")) {
          written.add(f.location());
        }
      });
      assertThat(written).hasSize(1);
      LogCatalog registrar = catalog(io, mode);
      TableIdentifier back = TableIdentifier.of(ns, "back");
      assertThat(dataFiles(registrar.registerTable(back, written.get(0))))
          .containsExactly("mem:///data/f2.parquet");
    }

    /** A record that fails a table update's condition is a conflict, with nothing staged again. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "APPEND_TM", "MEMLOG", "AZLOG_TM"})
    void aTableUpdateThatConflictsIsNotStagedAgain(LocalCatalogMode mode) {
      LogCatalog w0 = setUp(mode);
      LogCatalog w1 = catalog(io, mode);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(t).updateSchema()
          .addColumn("c", org.apache.iceberg.types.Types.IntegerType.get()).commit();
      assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      w1.loadTable(t).updateSchema()
          .addColumn("d", org.apache.iceberg.types.Types.IntegerType.get()).commit();

      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("(whole: ");
      // the update's, pinned to the version it read (a metadata file's location; an inline
      // table's schema change, which Iceberg commits once)
      assertThat(w0.log().counts().conflictReasons().keySet()).singleElement()
          .satisfies(reason -> assertThat(reason).startsWith("whole: "));
      assertThat(w0.log().counts().restaged()).isZero();
      LogCatalog reader = catalog(io, mode);
      assertThat(reader.tableExists(u)).isTrue();
      assertThat(reader.loadTable(t).schema().findField("c")).isNull();
    }

    /**
     * A drop of a table the transaction scanned, which another writer appended to since: rejected
     * on the drop's version, it is staged again only as far as its read's check on the read it
     * was rejected on, which fails it.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG_TM"})
    void aDropOfATableItScannedFailsWhereTheScanChanged(LocalCatalogMode mode) {
      LogCatalog w0 = setUp(mode);
      LogCatalog w1 = catalog(io, mode);
      append(w0, t, "f0");
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      try (CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
          txn.asCatalog().loadTable(t).newScan().planFiles()) {
        assertThat(tasks).hasSize(1);
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      assertThat(txn.asCatalog().dropTable(t, false)).isTrue();
      append(w1, t, "f1");

      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("changed since the transaction read it")
          .hasMessageContaining("read: advanced by append");
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      assertThat(catalog(io, mode).tableExists(t)).isTrue();
    }

    /** As a scanned read: a declared read of a table it drops, changed since. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "MEMLOG"})
    void aDropOfATableItDeclaredReadFailsWhereTheTableChanged(LocalCatalogMode mode) {
      LogCatalog w0 = setUp(mode);
      LogCatalog w1 = catalog(io, mode);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      txn.declareRead(t);
      assertThat(txn.asCatalog().dropTable(t, false)).isTrue();
      w1.loadTable(t).updateProperties().set("k", "w1").commit();

      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("read: version");
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      assertThat(catalog(io, mode).tableExists(t)).isTrue();
    }

    /** A record that fails a read's condition too is a conflict, with nothing staged again. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG"})
    void aDropWithAScannedReadThatChangedIsNotStagedAgain(LocalCatalogMode mode) {
      LogCatalog w0 = setUp(mode);
      LogCatalog w1 = catalog(io, mode);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      try (CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
          txn.asCatalog().loadTable(t).newScan().planFiles()) {
        assertThat(tasks).isEmpty();
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      append(w1, t, "f1");
      append(w1, u, "f2");

      assertThatThrownBy(txn::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThat(w0.log().counts().restaged()).isZero();
      assertThat(catalog(io, mode).tableExists(u)).isTrue();
    }

    /**
     * A blind write that loses again after it was staged again is a conflict: another writer
     * appends to the table it drops before its record's first write, and again before the first
     * write of the record staged again.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG_TM"})
    void aDropThatLosesAgainFails(LocalCatalogMode mode) {
      LogCatalog w0 = setUp(mode);
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      assertThat(txn.asCatalog().dropTable(t, false)).isTrue();
      boolean[] raced = {false, false};
      beforeEachWrite(mode, () -> {
        int staging = (int) w0.log().counts().restaged();
        if (staging < 2 && !raced[staging]) {
          raced[staging] = true;
          append(catalog(io, mode), t, "f" + (staging + 1));
        }
      });

      assertThatThrownBy(txn::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("(table: version)");
      noHooks(io, mode);
      assertThat(w0.log().counts().restaged()).isEqualTo(1);
      assertThat(dataFiles(catalog(io, mode).loadTable(t)))
          .containsExactlyInAnyOrder("mem:///data/f1.parquet", "mem:///data/f2.parquet");
    }
  }

  /**
   * Bug 180 (txn staged on deleted metadata), from havoc soak p60-s-1's faultB1.2, faultB2.3 and
   * faultB2.4: a catalog transaction's commit stages on the newest read its catalog has, which
   * may be older than the catalog, and loads there each table it changes, the ones it only drops
   * too. A pointer table another writer committed to since, past its {@code
   * write.metadata.previous-versions-max} with {@code write.metadata.delete-after-commit.enabled},
   * no longer has the metadata file that read names: the staging failed there ("table ... changed
   * since it was read", a CommitFailedException), and the commit with it, though the drop reads
   * nothing and binds to the read it stages on. It now stages again on a fresh read, as after a
   * refusal there; what the transaction read stays bound to the transaction's read.
   */
  @Nested
  class ATransactionStagedOnAReadWhoseMetadataFileIsGone {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");
    private final TableIdentifier u = TableIdentifier.of(ns, "u");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    /** A catalog whose pointer commits delete the metadata files older than the one before. */
    private LogCatalog writer(LocalCatalogMode mode) {
      return mode.catalog(io, WAREHOUSE, "c", Map.of(
          CatalogProperties.TABLE_DEFAULT_PREFIX
              + org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
          CatalogProperties.TABLE_DEFAULT_PREFIX
              + org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"));
    }

    private void append(LogCatalog writer, TableIdentifier table, String file) {
      writer.loadTable(table).newFastAppend().appendFile(dataFile(file)).commit();
    }

    /** A transaction of catalog {@code w0}, staged on a read whose metadata file of t is gone. */
    private record Raced(LogCatalog w0, CatalogTransaction txn) {}

    /**
     * w0, of {@code mode}, creates ns.t and ns.u; another writer, which keeps tables in metadata
     * files, commits to t once (leaving it a pointer table); w0's transaction stages what {@code
     * stage} stages; the other writer appends to t twice, the second commit deleting the metadata
     * file of t the transaction's read names, which is w0's newest read.
     */
    private Raced raced(LocalCatalogMode mode,
        java.util.function.Consumer<CatalogTransaction> stage,
        CatalogTransaction.IsolationLevel level) {
      LogCatalog w0 = writer(mode);
      w0.createNamespace(ns);
      w0.createTable(t, SCHEMA);
      w0.createTable(u, SCHEMA);
      LogCatalog other = writer(mode.sharedLog ? LocalCatalogMode.MEMLOG
          : mode.azureLog ? LocalCatalogMode.AZLOG
          : mode.streamLog ? LocalCatalogMode.KAFLOG
          : LocalCatalogMode.APPEND);
      append(other, t, "f0");
      CatalogTransaction txn = w0.createTransaction(level);
      stage.accept(txn);
      String read = w0.log().newest().state().location(t);
      assertThat(read).as("t's metadata file on the transaction's read").isNotNull();
      append(other, t, "f1");
      append(other, t, "f2");
      assertThat(io.newInputFile(read).exists()).as(read).isFalse();
      return new Raced(w0, txn);
    }

    /** The three traces: drops of a pointer table, by writers of each kind. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG", "KAFLOG", "CAS_ML", "AZLOG_TM"})
    void aDropLands(LocalCatalogMode mode) {
      Raced raced = raced(mode, txn -> {
        assertThat(txn.asCatalog().dropTable(t, false)).isTrue();
        txn.asCatalog().loadTable(u).newFastAppend().appendFile(dataFile("g0")).commit();
      }, CatalogTransaction.IsolationLevel.SERIALIZABLE);
      String kept = writer(mode).log().read().state().location(t);

      raced.txn().commitTransaction();

      assertThat(raced.w0().log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = writer(mode);
      assertThat(reader.listTables(ns)).containsExactly(u);
      assertThat(dataFiles(reader.loadTable(u))).containsExactly("mem:///data/g0.parquet");
      // the version the drop removed, the one the fresh read had, registers
      TableIdentifier back = TableIdentifier.of(ns, "back");
      assertThat(dataFiles(reader.registerTable(back, kept))).containsExactlyInAnyOrder(
          "mem:///data/f0.parquet", "mem:///data/f1.parquet", "mem:///data/f2.parquet");
    }

    /** A purge staged again purges the version the fresh read has, with every file it reaches. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "CAS_ML"})
    void aPurgeLandsAndDeletesTheVersionItDrops(LocalCatalogMode mode) {
      Raced raced = raced(mode, txn ->
          assertThat(txn.asCatalog().dropTable(t, true)).isTrue(),
          CatalogTransaction.IsolationLevel.SNAPSHOT);
      Table now = writer(mode).loadTable(t);
      Set<String> files = new java.util.TreeSet<>(dataFiles(now));
      for (org.apache.iceberg.Snapshot snapshot : now.snapshots()) {
        files.add(snapshot.manifestListLocation());
        snapshot.allManifests(now.io()).forEach(m -> files.add(m.path()));
      }
      files.add(writer(mode).log().read().state().location(t));

      raced.txn().commitTransaction();

      assertThat(raced.w0().log().counts().restaged()).isEqualTo(1);
      assertThat(writer(mode).tableExists(t)).isFalse();
      // three data files, three lists, three manifests and the metadata file
      assertThat(files).hasSize(10);
      for (String file : files) {
        assertThat(io.newInputFile(file).exists()).as(file).isFalse();
      }
    }

    /**
     * What the transaction read stays bound to its read: a scan of the table it drops, appended to
     * since, fails on the fresh read as a read changed, and the drop with it.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "MEMLOG"})
    void aDropOfATableItScannedFailsOnTheScan(LocalCatalogMode mode) {
      Raced raced = raced(mode, txn -> {
        try (CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
            txn.asCatalog().loadTable(t).newScan().planFiles()) {
          assertThat(tasks).hasSize(1);
        } catch (java.io.IOException e) {
          throw new java.io.UncheckedIOException(e);
        }
        assertThat(txn.asCatalog().dropTable(t, false)).isTrue();
      }, CatalogTransaction.IsolationLevel.SERIALIZABLE);

      assertThatThrownBy(raced.txn()::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("changed since the transaction read it")
          .hasMessageContaining("read: advanced by append");
      assertThat(raced.w0().log().counts().restaged()).isEqualTo(1);
      assertThat(dataFiles(writer(mode).loadTable(t))).hasSize(3);
    }

    /**
     * As a read: an update of a table that was a pointer table when the transaction loaded it
     * applies only on that version, which the fresh read no longer has, and the drop beside it
     * fails with it.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "MEMLOG", "CAS_ML"})
    void anUpdateOfTheTableStaysBoundToTheTransactionsRead(LocalCatalogMode mode) {
      Raced raced = raced(mode, txn -> {
        txn.asCatalog().loadTable(t).updateProperties().set("k", "txn").commit();
        assertThat(txn.asCatalog().dropTable(u, false)).isTrue();
      }, CatalogTransaction.IsolationLevel.SNAPSHOT);

      assertThatThrownBy(raced.txn()::commitTransaction)
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("table ns.t changed since the transaction read it");
      assertThat(raced.w0().log().counts().restaged()).isEqualTo(1);
      LogCatalog reader = writer(mode);
      assertThat(reader.tableExists(u)).isTrue();
      assertThat(reader.loadTable(t).properties()).doesNotContainKey("k");
    }
  }

  /** The inline-ML modes and merging encodings of Bug 178's merges. */
  static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
      mergedCountWriters() {
    List<org.junit.jupiter.params.provider.Arguments> cases = new ArrayList<>();
    for (LocalCatalogMode mode : List.of(LocalCatalogMode.APPEND_ML, LocalCatalogMode.CAS_ML,
        LocalCatalogMode.MEMLOG_ML)) {
      for (String encoding : List.of(PartitionVectorEncoding.NAME, ManifestWindowEncoding.NAME)) {
        cases.add(org.junit.jupiter.params.provider.Arguments.of(mode, encoding));
      }
    }
    return cases.stream();
  }

  /**
   * Bug 178 (merged snapshot keeps base's kept): a snapshot's {@code manifests-kept} counts the
   * manifests of its list that an earlier snapshot wrote ({@code
   * SnapshotProducer.buildManifestCountSummary}). A record merged on a table whose branch moved
   * since its writer read it lands its snapshot on the branch's head, its list the head's less what
   * it removes, with what it wrote, but kept the count its writer made on its base: off by as many
   * manifests as the commits since added or folded. Landing now recounts it, and {@code
   * manifests-created}, on the list where the snapshot lands; {@code manifests-replaced} counts
   * what the record itself rewrote, the same wherever it lands. Found reading Landing's late-bound
   * fields against SnapshotProducer.
   */
  @Nested
  class TheManifestCountsOfAMergedSnapshot {
    private final TableIdentifier id = TableIdentifier.of("ns", "t");

    /**
     * w0 stages each commit's first attempt on the table its operations hold. Unpaged: at a block
     * small enough that the race seals w0's parent's block, replay refuses w0's record whatever its
     * counts (SnapshotSealing.crossedSinceBase).
     */
    private Map<String, String> properties(String encoding) {
      return Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding,
          LogCatalogProperties.COMMIT_REFRESH, "never", LogCatalogProperties.SNAPSHOT_BLOCK, "0");
    }

    private Table create(LogCatalog w0, int formatVersion) {
      w0.createNamespace(id.namespace());
      return w0.buildTable(id, SCHEMA)
          .withProperty(org.apache.iceberg.TableProperties.FORMAT_VERSION,
              String.valueOf(formatVersion))
          // a merge append folds the manifests of its list once there are two
          .withProperty(org.apache.iceberg.TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
          .create();
    }

    /**
     * The current snapshot, as a reader loads it: w0's, merged onto {@code head} (w1's) with no
     * conflict, with the counts its list has, and {@code replaced} as w0 counted it.
     */
    private void assertMerged(LocalCatalogMode mode, InMemoryAtomicFileIO io, LogCatalog w0,
        long head, int created, int kept, int replaced) {
      assertThat(w0.log().counts().conflicts()).as("w0's record was merged").isZero();
      Table table = mode.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id);
      org.apache.iceberg.Snapshot merged = table.currentSnapshot();
      assertThat(merged.parentId()).isEqualTo(head);
      int onList = 0;
      int keptOnList = 0;
      for (ManifestFile manifest : merged.allManifests(table.io())) {
        if (manifest.snapshotId() != null && manifest.snapshotId() == merged.snapshotId()) {
          onList++;
        } else if (manifest.snapshotId() != null) {
          keptOnList++;
        }
      }
      assertThat(merged.summary())
          .containsEntry(org.apache.iceberg.SnapshotSummary.CREATED_MANIFESTS_COUNT,
              String.valueOf(onList))
          .containsEntry(org.apache.iceberg.SnapshotSummary.KEPT_MANIFESTS_COUNT,
              String.valueOf(keptOnList));
      assertThat(List.of(onList, keptOnList)).isEqualTo(List.of(created, kept));
      assertThat(merged.summary())
          .containsEntry(org.apache.iceberg.SnapshotSummary.REPLACED_MANIFESTS_COUNT,
              String.valueOf(replaced));
    }

    /** w0 appends on [m1]; w1 appended twice since: w0's lands on [m3, m2, m1]. */
    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#mergedCountWriters")
    void afterCommitsThatAddedManifests(LocalCatalogMode mode, String encoding) {
      for (int formatVersion : List.of(2, 3)) {
        InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
        LogCatalog w0 = mode.catalog(io, WAREHOUSE, "c", properties(encoding));
        Table t0 = create(w0, formatVersion);
        LogCatalog w1 = mode.catalog(io, WAREHOUSE, "c", properties(encoding));
        t0.newFastAppend().appendFile(dataFile("f1")).commit();
        Table t1 = w1.loadTable(id);
        t1.newFastAppend().appendFile(dataFile("f2")).commit();
        t1.newFastAppend().appendFile(dataFile("f3")).commit();

        t0.newFastAppend().appendFile(dataFile("f4")).commit();

        assertMerged(mode, io, w0, t1.currentSnapshot().snapshotId(), 1, 3, 0);
      }
    }

    /** w0 appends on [m2, m1]; w1's merge append since folded them: w0's lands on [M]. */
    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#mergedCountWriters")
    void afterACommitThatFoldedManifests(LocalCatalogMode mode, String encoding) {
      for (int formatVersion : List.of(2, 3)) {
        InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
        LogCatalog w0 = mode.catalog(io, WAREHOUSE, "c", properties(encoding));
        Table t0 = create(w0, formatVersion);
        LogCatalog w1 = mode.catalog(io, WAREHOUSE, "c", properties(encoding));
        t0.newFastAppend().appendFile(dataFile("f1")).commit();
        t0.newFastAppend().appendFile(dataFile("f2")).commit();
        Table t1 = w1.loadTable(id);
        t1.newAppend().appendFile(dataFile("f3")).commit();
        assertThat(t1.currentSnapshot().allManifests(t1.io())).hasSize(1);

        t0.newFastAppend().appendFile(dataFile("f4")).commit();

        assertMerged(mode, io, w0, t1.currentSnapshot().snapshotId(), 1, 1, 0);
      }
    }

    /**
     * w0's merge append folds [m4, m2, m1] into [M]; w1 appended since: w0's lands on [m3, m2,
     * m1], its list [M, m3].
     */
    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#mergedCountWriters")
    void aRecordThatFoldsManifestsAfterACommitThatAddedOne(LocalCatalogMode mode,
        String encoding) {
      for (int formatVersion : List.of(2, 3)) {
        InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
        LogCatalog w0 = mode.catalog(io, WAREHOUSE, "c", properties(encoding));
        Table t0 = create(w0, formatVersion);
        LogCatalog w1 = mode.catalog(io, WAREHOUSE, "c", properties(encoding));
        t0.newFastAppend().appendFile(dataFile("f1")).commit();
        t0.newFastAppend().appendFile(dataFile("f2")).commit();
        Table t1 = w1.loadTable(id);
        t1.newFastAppend().appendFile(dataFile("f3")).commit();

        t0.newAppend().appendFile(dataFile("f4")).commit();

        assertMerged(mode, io, w0, t1.currentSnapshot().snapshotId(), 1, 1, 2);
      }
    }
  }

  /**
   * S2 for a copy of a rejected record whose retry's snapshot is sealed (snapshot paging at block
   * 2, window 1). Iceberg's retry of a rejected record R1 is a record R2 of another id with R1's
   * snapshot S and manifest M (a producer keeps both across retries). R1, a fast append on P by a
   * writer that inlines manifest lists, lands just after a commit H by one that does not (main's
   * head has a list file, which the merge cannot build on), and R2 lands on H. Commits on main
   * then seal S's block (and P's and H's), a merge append folds M into another manifest, so that
   * the pool no longer holds M once S's block seals, and a tag on P brings P back inline; main is
   * never reset, and nothing is removed. A copy of R1 (on a log of blind appends, a resend that
   * lands late) is judged afresh, since R1 never applied, and Landing's checks that its snapshot
   * id and its manifest are not in the table read only what is inline, while the removal stamp
   * that the Kept check waits on has not moved. The copy stays rejected: its walk of main's
   * history back to P ({@link SnapshotSealing#reason}, for a record landing past the version it
   * read) meets a sealed snapshot, S itself once all else there is back inline; once S is back
   * too, the sealing line holds it: since R1's base it crossed the blocks numbered after it
   * ({@link SnapshotSealing#crossedSinceBase}). Found reviewing Landing's duplicate checks against
   * paging.
   */
  @Nested
  class ACopyOfARecordWhoseRetrysSnapshotIsSealed {
    private final PagedLog paged = new PagedLog();
    private final TableIdentifier id = paged.id;
    private final InMemoryAtomicFileIO io = paged.io;
    private final InMemorySharedLog log = paged.log;

    @ParameterizedTest
    @ValueSource(strings = {
        PartitionVectorEncoding.NAME, BlindAppendEncoding.NAME, ManifestWindowEncoding.NAME})
    void staysRejectedOnceItsRetrysSnapshotIsSealedAndItsParentBroughtBack(String encoding) {
      Map<String, String> properties = PagedLog.properties(encoding);
      LogCatalog writer = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties);
      writer.createNamespace(id.namespace());
      writer.createTable(id, SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(),
          Map.of(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2"));
      writer.loadTable(id).newFastAppend().appendFile(dataFile("a")).commit();
      writer.loadTable(id).newFastAppend().appendFile(dataFile("b")).commit();
      long parent = writer.loadTable(id).currentSnapshot().snapshotId();
      LogCatalog other = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties);
      LogCatalog listFiles = LocalCatalogMode.MEMLOG_TM.catalog(io, WAREHOUSE, "c", properties);

      // R1, kept as it is appended, just after H; its retry R2 lands on H
      byte[] r1 = paged.firstRecord(
          () -> listFiles.loadTable(id).newFastAppend().appendFile(dataFile("h")).commit(),
          () -> writer.loadTable(id).newFastAppend().appendFile(dataFile("r")).commit());
      Replay.Result<CatalogState.Builder> landed =
          paged.replay(LogEnvelope.decodeRecord(r1).id());
      assertThat(landed.outcome()).as("R1 where it landed").isEqualTo(Replay.Outcome.REJECTED);
      Table table = other.loadTable(id);
      org.apache.iceberg.Snapshot retry = table.currentSnapshot();
      long s = retry.snapshotId();
      List<String> written = new ArrayList<>();
      for (ManifestFile manifest : retry.allManifests(table.io())) {
        if (manifest.snapshotId() != null && manifest.snapshotId() == s) {
          written.add(manifest.path());
        }
      }
      assertThat(written).as("M, the manifest R2 wrote").hasSize(1);
      String m = written.get(0);
      InlineDeltaCodec.DecodedDelta delta = paged.delta(r1);
      String prefix = paged.replay(null).builder().build().manifestListPrefix(paged.tableId());
      List<String> sent = new ArrayList<>();
      for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
        if (update instanceof InlineDeltaCodec.AddSnapshotUpdate) {
          InlineDeltaCodec.AddSnapshotUpdate add = (InlineDeltaCodec.AddSnapshotUpdate) update;
          assertThat(add.snapshotId).as("R1's snapshot, R2's").isEqualTo(s);
          assertThat(add.parentSnapshotId).as("R1's parent").isEqualTo(parent);
        } else if (update instanceof InlineDeltaCodec.AddManifestUpdate) {
          sent.add(InlineDeltaCodec.resolvedPath(
              ((InlineDeltaCodec.AddManifestUpdate) update).manifest, prefix));
        }
      }
      assertThat(sent).as("R1's manifests, R2's").containsExactly(m);
      assertThat(retry.parentId()).as("R2's parent, H").isNotEqualTo(parent);
      long h = retry.parentId();

      Map<String, String> reasons = new java.util.LinkedHashMap<>();
      reasons.put("R1 where it landed", landed.rejection());
      reasons.put("a copy just after R2", paged.copyRejected(r1));

      // Main moves on (y, z merging M into another manifest, w): S's block seals with y, P's
      // with H, and M leaves the pool
      table.newFastAppend().appendFile(dataFile("y")).commit();
      long y = table.currentSnapshot().snapshotId();
      table.newAppend().appendFile(dataFile("z")).commit();
      table.newFastAppend().appendFile(dataFile("w")).commit();
      CatalogState state = paged.state();
      for (long sealed : List.of(parent, h, s, y)) {
        assertThat(paged.inline(state, sealed)).as("%s inline", sealed).isFalse();
        assertThat(state.sealedBlockOf(paged.tableId(), sealed)).as("%s sealed", sealed)
            .isNotNull();
      }
      assertThat(state.manifestPool(paged.tableId())).as("the pool").doesNotContainKey(m);
      reasons.put("S sealed, M out of the pool", paged.copyRejected(r1));

      // A tag on P brings it back inline
      paged.tag(other, parent);
      state = paged.state();
      assertThat(paged.inline(state, parent)).as("P inline").isTrue();
      assertThat(paged.inline(state, s)).as("S inline").isFalse();
      assertThat(state.manifestPool(paged.tableId())).as("the pool").doesNotContainKey(m);
      reasons.put("P brought back", paged.copyRejected(r1));

      // Tags bring back the rest of main's history back to P, but S
      paged.tag(other, y);
      paged.tag(other, h);
      state = paged.state();
      TableFields fields = state.inlineTable(paged.tableId()).fields();
      for (long at = fields.currentSnapshotId; at != parent; ) {
        if (at != s) {
          assertThat(paged.inline(state, at)).as("%s inline", at).isTrue();
        }
        at = at == s ? h : fields.snapshot(at).parentId();
      }
      assertThat(paged.inline(state, s)).as("S inline").isFalse();
      reasons.put("all but S back", paged.copyRejected(r1));

      // And S
      paged.tag(other, s);
      assertThat(paged.inline(paged.state(), s)).as("S inline").isTrue();
      reasons.put("S back", paged.copyRejected(r1));

      // The copy lands: the table holds S once, and R's file once
      log.append(r1, null);
      Table read = LocalCatalogMode.MEMLOG_ML.catalog(io, WAREHOUSE, "c", properties).loadTable(id);
      assertThat(Lists.newArrayList(read.snapshots()))
          .filteredOn(snapshot -> snapshot.snapshotId() == s).hasSize(1);
      assertThat(dataFiles(read)).containsExactly(
          "mem:///data/a.parquet", "mem:///data/b.parquet", "mem:///data/h.parquet",
          "mem:///data/r.parquet", "mem:///data/w.parquet", "mem:///data/y.parquet",
          "mem:///data/z.parquet");
      CheckpointRoundTrip.assertEveryCheckpoint(log);

      // Just after R2, Landing's check of its manifest (the pool holds M, with S's list) or
      // manifest-window's window (H's list is a file); where S is sealed, the walk of main back to
      // P meets a sealed snapshot, S itself at the last; once S is back, the sealing line, which
      // has passed the blocks numbered after R1's base
      boolean window = encoding.equals(ManifestWindowEncoding.NAME);
      String inline = window ? "window: a snapshot without an inline list"
          : "merge: a manifest it wrote is in the table already";
      Map<String, String> expected = new java.util.LinkedHashMap<>();
      expected.put("R1 where it landed", window ? inline
          : "merge: the head of its branch has no inline manifest list");
      expected.put("a copy just after R2", inline);
      expected.put("S sealed, M out of the pool", "sealed: parent " + parent);
      expected.put("P brought back", "sealed: window reaches " + y);
      expected.put("all but S back", "sealed: window reaches " + s);
      expected.put("S back", "sealed: a snapshot added since its base");
      assertThat(reasons).as("P %s, H %s, S %s, y %s", parent, h, s, y)
          .containsExactlyEntriesOf(expected);
    }
  }

  /**
   * Bug 179 (sealed rejection not stable): S2 for a record rejected because a snapshot it needs is
   * sealed ({@link SnapshotSealing#reason}): its parent, or, landing past the version it read, a
   * snapshot of its branch's history back to its parent. A sealed snapshot comes back inline when a
   * record brings it back (a tag or branch on it), so such a rejection must hold by more than the
   * sealing. R1, a
   * fast append on main's head P by a writer that inlines manifest lists, lands after another
   * writer's appends have sealed P, or the history back to it, and is rejected. Its writer has no
   * retries left, so the commit fails, and its cleanup deletes the manifest M it wrote. Tags then
   * bring back what was sealed (never resetting main, removing nothing), and a copy of R1 lands (on
   * a log of blind appends, a resend that lands late): R1 never applied, so it is judged afresh.
   * It must stay rejected, or a commit reported failed takes effect, naming a manifest its writer
   * deleted: under partition-vector, blind-append and manifest-window it applied, main's head
   * became R1's snapshot, and a scan of main failed on the missing M. It is held by the sealing
   * line ({@link SnapshotSealing#crossedSinceBase}): since R1's base it crossed the block of R1's
   * parent, or of the snapshots numbered after its base. A ref move rejected for its sealed target
   * stays rejected: past the version it read it is a ref reset, which Iceberg commits once.
   */
  @Nested
  class ARecordRejectedForASealedSnapshot {
    private final PagedLog paged = new PagedLog();

    /** A catalog of the inline-ML mode on the log whose table commits do not retry. */
    private LogCatalog catalog(String encoding) {
      Map<String, String> properties = PagedLog.properties(encoding);
      properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX
          + org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES, "0");
      return LocalCatalogMode.MEMLOG_ML.catalog(paged.io, WAREHOUSE, "c", properties);
    }

    /** Creates the table (v2, unpartitioned) with a fast append of each of {@code files}. */
    private long create(LogCatalog catalog, String... files) {
      catalog.createNamespace(paged.id.namespace());
      catalog.createTable(paged.id, SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(),
          Map.of(org.apache.iceberg.TableProperties.FORMAT_VERSION, "2"));
      for (String file : files) {
        catalog.loadTable(paged.id).newFastAppend().appendFile(dataFile(file)).commit();
      }
      return catalog.loadTable(paged.id).currentSnapshot().snapshotId();
    }

    /**
     * R1, {@code operation}'s first record, with fast appends of {@code racing} by {@code other}
     * committed just before it is appended: rejected where it lands for {@code reason}, and the
     * operation fails.
     */
    private byte[] rejected(LogCatalog other, List<String> racing, Runnable operation,
        String reason) {
      Throwable[] thrown = {null};
      byte[] r1 = paged.firstRecord(() -> {
        for (String file : racing) {
          other.loadTable(paged.id).newFastAppend().appendFile(dataFile(file)).commit();
        }
      }, () -> thrown[0] = org.assertj.core.api.Assertions.catchThrowable(operation::run));
      assertThat(thrown[0]).as("R1's commit").isInstanceOf(CommitFailedException.class)
          .hasMessageContaining(reason);
      Replay.Result<CatalogState.Builder> landed =
          paged.replay(LogEnvelope.decodeRecord(r1).id());
      assertThat(landed.outcome()).as("R1 where it landed").isEqualTo(Replay.Outcome.REJECTED);
      assertThat(landed.rejection()).as("R1 where it landed").isEqualTo(reason);
      return r1;
    }

    /** The manifest R1's delta adds, which its writer's cleanup deleted. */
    private String deletedManifest(byte[] r1) {
      String prefix = paged.state().manifestListPrefix(paged.tableId());
      List<String> sent = new ArrayList<>();
      for (InlineDeltaCodec.DeltaUpdate update : paged.delta(r1).updates) {
        if (update instanceof InlineDeltaCodec.AddManifestUpdate) {
          sent.add(InlineDeltaCodec.resolvedPath(
              ((InlineDeltaCodec.AddManifestUpdate) update).manifest, prefix));
        }
      }
      assertThat(sent).as("M, R1's manifest").hasSize(1);
      assertThat(paged.io.newInputFile(sent.get(0)).exists())
          .as("M, after R1's writer cleaned up").isFalse();
      return sent.get(0);
    }

    /** R1's new snapshot. */
    private long snapshot(byte[] r1) {
      for (InlineDeltaCodec.DeltaUpdate update : paged.delta(r1).updates) {
        if (update instanceof InlineDeltaCodec.AddSnapshotUpdate) {
          return ((InlineDeltaCodec.AddSnapshotUpdate) update).snapshotId;
        }
      }
      throw new AssertionError("R1 adds no snapshot");
    }

    /**
     * Tags each sealed snapshot of main's history from its head back to {@code parent}, which
     * included, and checks that every one is inline then: a walk of main back to P meets no
     * sealed snapshot.
     */
    private void bringBack(LogCatalog other, long parent) {
      bringBack(other, org.apache.iceberg.SnapshotRef.MAIN_BRANCH, parent);
    }

    /** As {@link #bringBack(LogCatalog, long)}, for the history of {@code branch}. */
    private void bringBack(LogCatalog other, String branch, long parent) {
      Table table = other.loadTable(paged.id);
      List<Long> history = new ArrayList<>();
      for (long at = table.refs().get(branch).snapshotId(); ; at = table.snapshot(at).parentId()) {
        history.add(at);
        if (at == parent) {
          break;
        }
      }
      CatalogState state = paged.state();
      for (long at : history) {
        if (state.sealedBlockOf(paged.tableId(), at) != null) {
          paged.tag(other, at);
        }
      }
      CatalogState back = paged.state();
      for (long at : history) {
        assertThat(paged.inline(back, at)).as("%s of %s's history inline", at, branch).isTrue();
      }
    }

    /**
     * Checks that a copy of R1 landing now is rejected, for {@code reason}, and, once it lands,
     * changes nothing: no snapshot R1 added, no file R1 appended, and every file main names
     * readable.
     */
    private void assertCopyRejected(byte[] r1, String encoding, String reason) {
      Replay.Result<CatalogState.Builder> copy = paged.copy(r1);
      assertThat(copy.outcome()).as("a copy of R1 (S2)").isEqualTo(Replay.Outcome.REJECTED);
      assertThat(copy.rejection()).as("a copy of R1").isEqualTo(reason);
      paged.log.append(r1, null);
      Table read = catalog(encoding).loadTable(paged.id);
      long s = snapshot(r1);
      assertThat(Lists.newArrayList(read.snapshots()))
          .filteredOn(snapshot -> snapshot.snapshotId() == s).isEmpty();
      assertThat(dataFiles(read)).doesNotContain("mem:///data/r.parquet");
      CheckpointRoundTrip.assertEveryCheckpoint(paged.log);
    }

    /**
     * P mid-block (block 1: P, x): x, y and z seal it, and R1 is rejected for its parent. Tags
     * bring back P and x; y and z, past the sealing line, are inline.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        PartitionVectorEncoding.NAME, BlindAppendEncoding.NAME, ManifestWindowEncoding.NAME})
    void aRecordRejectedForItsSealedParentStaysRejectedOnceItsHistoryIsBack(String encoding) {
      LogCatalog writer = catalog(encoding);
      long parent = create(writer, "a", "b");
      LogCatalog other = catalog(encoding);
      byte[] r1 = rejected(other, List.of("x", "y", "z"),
          () -> writer.loadTable(paged.id).newFastAppend().appendFile(dataFile("r")).commit(),
          "sealed: parent " + parent);
      deletedManifest(r1);
      bringBack(other, parent);
      assertCopyRejected(r1, encoding, "sealed: a snapshot added since its base");
    }

    /**
     * P at a block's end (block 1: b, P): x and y seal it, and R1 is rejected for its parent; the
     * block of the snapshots numbered after R1's base (x, y) is not sealed. A tag brings P back.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        PartitionVectorEncoding.NAME, BlindAppendEncoding.NAME, ManifestWindowEncoding.NAME})
    void aRecordRejectedForItsSealedParentStaysRejectedOnceItIsBack(String encoding) {
      LogCatalog writer = catalog(encoding);
      long parent = create(writer, "a", "b", "c");
      LogCatalog other = catalog(encoding);
      byte[] r1 = rejected(other, List.of("x", "y"),
          () -> writer.loadTable(paged.id).newFastAppend().appendFile(dataFile("r")).commit(),
          "sealed: parent " + parent);
      deletedManifest(r1);
      CatalogState state = paged.state();
      Table table = other.loadTable(paged.id);
      long y = table.currentSnapshot().snapshotId();
      long x = table.snapshot(y).parentId();
      assertThat(paged.inline(state, x)).as("x inline").isTrue();
      assertThat(paged.inline(state, y)).as("y inline").isTrue();
      bringBack(other, parent);
      assertCopyRejected(
          r1, encoding, "sealed: parent " + parent + ", its block sealed since its base");
    }

    /**
     * P tagged, so it stays inline as its block seals; x, sealed with it, is in main's history
     * back to P, and R1 is rejected for its window. A tag brings x back.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        PartitionVectorEncoding.NAME, BlindAppendEncoding.NAME, ManifestWindowEncoding.NAME})
    void aRecordRejectedForItsSealedWindowStaysRejectedOnceItIsBack(String encoding) {
      LogCatalog writer = catalog(encoding);
      long parent = create(writer, "a", "b");
      LogCatalog other = catalog(encoding);
      paged.tag(other, parent);
      long[] x = {0L};
      byte[] r1 = paged.firstRecord(() -> {
        other.loadTable(paged.id).newFastAppend().appendFile(dataFile("x")).commit();
        x[0] = other.loadTable(paged.id).currentSnapshot().snapshotId();
        other.loadTable(paged.id).newFastAppend().appendFile(dataFile("y")).commit();
        other.loadTable(paged.id).newFastAppend().appendFile(dataFile("z")).commit();
      }, () -> assertThatThrownBy(
          () -> writer.loadTable(paged.id).newFastAppend().appendFile(dataFile("r")).commit())
          .isInstanceOf(CommitFailedException.class));
      Replay.Result<CatalogState.Builder> landed =
          paged.replay(LogEnvelope.decodeRecord(r1).id());
      assertThat(landed.rejection()).as("R1 where it landed")
          .isEqualTo("sealed: window reaches " + x[0]);
      deletedManifest(r1);
      bringBack(other, parent);
      assertCopyRejected(r1, encoding, "sealed: a snapshot added since its base");
    }

    /**
     * R1 appends to branch {@code b}, whose head P is older than main's: main's appends since b
     * was made crossed P's block while b held P inline, before R1 read the table. x, y and z on b
     * seal x, in b's history back to P, and R1 is rejected for its window. A tag brings x back;
     * only the line's crossing of the block after R1's base holds the copy, P's block having been
     * crossed before it.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        PartitionVectorEncoding.NAME, BlindAppendEncoding.NAME, ManifestWindowEncoding.NAME})
    void aRecordRejectedForItsBranchsSealedWindowStaysRejectedOnceItIsBack(String encoding) {
      LogCatalog writer = catalog(encoding);
      long parent = create(writer, "a", "b");
      writer.loadTable(paged.id).manageSnapshots().createBranch("b", parent).commit();
      for (String file : List.of("c", "d", "e", "f")) {
        writer.loadTable(paged.id).newFastAppend().appendFile(dataFile(file)).commit();
      }
      LogCatalog other = catalog(encoding);
      long[] x = {0L};
      byte[] r1 = paged.firstRecord(() -> {
        for (String file : List.of("x", "y", "z")) {
          other.loadTable(paged.id).newFastAppend().appendFile(dataFile(file)).toBranch("b")
              .commit();
          if (x[0] == 0L) {
            x[0] = other.loadTable(paged.id).refs().get("b").snapshotId();
          }
        }
      }, () -> assertThatThrownBy(() -> writer.loadTable(paged.id).newFastAppend()
          .appendFile(dataFile("r")).toBranch("b").commit())
          .isInstanceOf(CommitFailedException.class));
      assertThat(paged.inline(paged.state(), parent)).as("P inline").isTrue();
      Replay.Result<CatalogState.Builder> landed =
          paged.replay(LogEnvelope.decodeRecord(r1).id());
      assertThat(landed.rejection()).as("R1 where it landed")
          .isEqualTo("sealed: window reaches " + x[0]);
      deletedManifest(r1);
      bringBack(other, "b", parent);
      assertCopyRejected(r1, encoding, "sealed: a snapshot added since its base");
    }

    /**
     * R1 creates a tag on P, which x, y and z seal: it is rejected for its target. A tag brings P
     * back; a copy of R1 is a ref reset on a version it did not read, which Iceberg commits once.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        PartitionVectorEncoding.NAME, BlindAppendEncoding.NAME, ManifestWindowEncoding.NAME})
    void aRefMoveRejectedForItsSealedTargetStaysRejectedOnceItIsBack(String encoding) {
      LogCatalog writer = catalog(encoding);
      long parent = create(writer, "a", "b");
      LogCatalog other = catalog(encoding);
      byte[] r1 = rejected(other, List.of("x", "y", "z"),
          () -> writer.loadTable(paged.id).manageSnapshots().createTag("r1", parent).commit(),
          "sealed: ref r1 to " + parent);
      paged.tag(other, parent);
      assertThat(paged.inline(paged.state(), parent)).as("P inline").isTrue();
      assertThat(paged.copyRejected(r1)).as("a copy of R1")
          .isEqualTo("whole: commit once: a ref reset");
      paged.log.append(r1, null);
      assertThat(catalog(encoding).loadTable(paged.id).refs()).doesNotContainKey("r1");
      CheckpointRoundTrip.assertEveryCheckpoint(paged.log);
    }
  }

  /**
   * A table {@code ns.t} on a shared log whose catalogs page snapshots at block 2, window 1, and
   * what tests of sealing read of its records: replays of the log, a record kept as it is
   * appended, a copy of one judged at the log's tail.
   */
  private static final class PagedLog {
    final TableIdentifier id = TableIdentifier.of("ns", "t");
    final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    final InMemorySharedLog log = LocalCatalogMode.sharedLog(io, CATALOG);
    private int tags = 0;

    /** A catalog's properties: {@code encoding}, and paging at block 2, window 1. */
    static Map<String, String> properties(String encoding) {
      Map<String, String> properties = new HashMap<>();
      properties.put(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      properties.put(LogCatalogProperties.SNAPSHOT_BLOCK, "2");
      properties.put(LogCatalogProperties.SNAPSHOT_WINDOW, "1");
      // no compaction: the log's records replay from its first checkpoint
      properties.put(LogCatalogProperties.MAX_APPEND_COUNT, "1000");
      properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX
          + org.apache.iceberg.TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0");
      // a merge append folds the manifests of its list once there are two
      properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX
          + org.apache.iceberg.TableProperties.MANIFEST_MIN_MERGE_COUNT, "2");
      return properties;
    }

    /**
     * The first record {@code operation} appends to the log, with {@code window} committed just
     * before it is appended.
     */
    byte[] firstRecord(Runnable window, Runnable operation) {
      byte[][] record = {null};
      boolean[] in = {false};
      log.intercept(new InMemorySharedLog.Interceptor() {
        @Override
        public InMemorySharedLog.WriteFault beforeWrite(
            InMemorySharedLog.Request request, byte[] payload) {
          if (request == InMemorySharedLog.Request.APPEND && record[0] == null && !in[0]) {
            record[0] = payload;
            in[0] = true;
            try {
              window.run();
            } finally {
              in[0] = false;
            }
          }
          return InMemorySharedLog.WriteFault.NONE;
        }
      });
      try {
        operation.run();
      } finally {
        log.intercept(new InMemorySharedLog.Interceptor() {});
      }
      assertThat(record[0]).isNotNull();
      return record[0];
    }

    /** The replay of the log's records, watching {@code watch}. */
    Replay.Result<CatalogState.Builder> replay(java.util.UUID watch) {
      return Replay.replay(
          CatalogStateMachine.INSTANCE, log.checkpoints().get(0L), log.records(), watch);
    }

    CatalogState state() {
      return replay(null).builder().build();
    }

    int tableId() {
      return replay(null).builder().build().tableId(id);
    }

    boolean inline(CatalogState state, long snapshotId) {
      return state.inlineTable(tableId()).fields().snapshot(snapshotId) != null;
    }

    /** The delta of the table update {@code record} carries. */
    InlineDeltaCodec.DecodedDelta delta(byte[] record) {
      for (ProtoCodec.Action action : ProtoCodec.decodeIntention(
          LogEnvelope.decodeRecord(record).intention()).actions()) {
        if (action instanceof ProtoCodec.UpdateTableInlineAction) {
          return ((ProtoCodec.UpdateTableInlineAction) action).table().delta();
        }
      }
      throw new AssertionError("no table update");
    }

    /**
     * Why a copy of {@code record} landing at the log's tail is rejected there; fails if it
     * applies (a read it fails throws).
     */
    String copyRejected(byte[] record) {
      Replay.Result<CatalogState.Builder> copy = copy(record);
      assertThat(copy.outcome()).as("a copy of R1 at the tail").isEqualTo(Replay.Outcome.REJECTED);
      return copy.rejection();
    }

    /** A copy of {@code record} replayed at the log's tail (a read it fails throws). */
    Replay.Result<CatalogState.Builder> copy(byte[] record) {
      Replay.Result<CatalogState.Builder> tail = replay(null);
      return Replay.replayOnto(CatalogStateMachine.INSTANCE, tail.builder(), tail.committed(),
          tail.logId(), tail.intentionRecords(), List.of(record),
          LogEnvelope.decodeRecord(record).id());
    }

    /** Tags {@code snapshotId}, by a name in a ref bucket other than main's. */
    void tag(LogCatalog catalog, long snapshotId) {
      int buckets = 16; // the catalog's default
      String name;
      do {
        name = "keep" + tags++;
      } while (BucketHash.MURMUR3_X86_32.bucket(name, buckets)
          == BucketHash.MURMUR3_X86_32.bucket(org.apache.iceberg.SnapshotRef.MAIN_BRANCH, buckets));
      catalog.loadTable(id).manageSnapshots().createTag(name, snapshotId).commit();
    }
  }

  /**
   * A snapshot's summary in its record (catalog.proto CompactSummary): the counts replay derives
   * where the record lands, the totals and, for a snapshot with an inline list, its manifests
   * created and kept, are sent only where the summary differs from what replay derives on the
   * record's base, and named absent ({@code absent_counts}) where the summary lacks one replay
   * would derive (SPEC_TM.md "Derived counts"). Each case commits through the catalog, and a fresh
   * reader loads every snapshot's summary exactly as its writer committed it.
   */
  @Nested
  class TheDerivedCountsOfASnapshotsSummary {
    private final TableIdentifier id = TableIdentifier.of("ns", "t");

    private Table create(LogCatalog catalog) {
      catalog.createNamespace(id.namespace());
      return catalog.createTable(id, SCHEMA);
    }

    /** The new snapshots of the table deltas in the catalog file of {@code io}, in order. */
    private List<InlineDeltaCodec.DecodedDelta> deltas(InMemoryAtomicFileIO io) throws IOException {
      byte[] bytes;
      try (InputStream in = io.newInputFile(CATALOG).newStream()) {
        bytes = in.readAllBytes();
      }
      List<InlineDeltaCodec.DecodedDelta> deltas = new ArrayList<>();
      for (ProtoCodec.Transaction record : CatalogTestSupport.decodeRecords(bytes)) {
        for (Object action : record.actions()) {
          if (action instanceof ProtoCodec.UpdateTableInlineAction
              && ((ProtoCodec.UpdateTableInlineAction) action).deltaBytes != null) {
            deltas.add(InlineDeltaCodec.decodeDelta(
                ((ProtoCodec.UpdateTableInlineAction) action).deltaBytes));
          }
        }
      }
      return deltas;
    }

    /** The record's AddSnapshot of {@code snapshotId}, as it decodes. */
    private InlineDeltaCodec.AddSnapshotUpdate sent(InMemoryAtomicFileIO io, long snapshotId)
        throws IOException {
      for (InlineDeltaCodec.DecodedDelta delta : deltas(io)) {
        for (InlineDeltaCodec.DeltaUpdate update : delta.updates) {
          if (update instanceof InlineDeltaCodec.AddSnapshotUpdate
              && ((InlineDeltaCodec.AddSnapshotUpdate) update).snapshotId == snapshotId) {
            return (InlineDeltaCodec.AddSnapshotUpdate) update;
          }
        }
      }
      throw new AssertionError("no record adds snapshot " + snapshotId);
    }

    /** The derived counts {@code add}'s record states. */
    private Map<String, String> statedCounts(InlineDeltaCodec.AddSnapshotUpdate add) {
      Map<String, String> stated = new HashMap<>();
      add.summary.forEach((key, value) -> {
        if (InlineDeltaCodec.derived(key)) {
          stated.put(key, value);
        }
      });
      return stated;
    }

    /** Every snapshot of {@code written} loads with its summary through a fresh reader. */
    private void assertReadsBack(LocalCatalogMode mode, InMemoryAtomicFileIO io, Table written) {
      written.refresh();
      Table read = mode.catalog(io, WAREHOUSE, "c", Map.of()).loadTable(id);
      List<Long> ids = new ArrayList<>();
      written.snapshots().forEach(snapshot -> ids.add(snapshot.snapshotId()));
      assertThat(ids).isNotEmpty();
      for (long snapshotId : ids) {
        assertThat(read.snapshot(snapshotId).summary())
            .as("snapshot %s", snapshotId)
            .isEqualTo(written.snapshot(snapshotId).summary());
      }
    }

    /** The bytes a CompactSummary field of {@code key} with {@code value} takes. */
    private int fieldBytes(String key, String value) {
      Map<String, Integer> fields = Map.of(
          "total-data-files", 5, "total-records", 6, "total-files-size", 7,
          "total-delete-files", 9, "total-equality-deletes", 10, "total-position-deletes", 11,
          "manifests-created", 17, "manifests-kept", 19);
      int bytes = fields.get(key) < 16 ? 1 : 2;
      for (long v = Long.parseLong(value); ; v >>>= 7) {
        bytes++;
        if (v < 128) {
          return bytes;
        }
      }
    }

    /**
     * A fast append on a table with history sends none: its totals are its parent's plus what it
     * adds, and its list is its parent's with the one manifest it wrote. Its record is shorter, by
     * exactly the bytes of the eight fields, than the same record stating them all.
     */
    @Test
    void aFastAppendSendsNone() throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND_ML);
      Table table = create(catalog);
      table.newFastAppend().appendFile(dataFile("f1")).commit();
      table.newFastAppend().appendFile(dataFile("f2")).commit();
      org.apache.iceberg.Snapshot head = table.currentSnapshot();

      InlineDeltaCodec.AddSnapshotUpdate add = sent(io, head.snapshotId());
      assertThat(statedCounts(add)).isEmpty();
      assertThat(add.absentCounts).isEmpty();
      assertThat(head.summary())
          .containsEntry("total-records", "2")
          .containsEntry("manifests-created", "1")
          .containsEntry("manifests-kept", "1");
      assertReadsBack(LocalCatalogMode.APPEND_ML, io, table);

      // the same record with every derived count stated, as the summary has it
      List<InlineDeltaCodec.DecodedDelta> deltas = deltas(io);
      InlineDeltaCodec.DecodedDelta delta = deltas.get(deltas.size() - 1);
      add = (InlineDeltaCodec.AddSnapshotUpdate) delta.updates.get(0);
      assertThat(add.snapshotId).isEqualTo(head.snapshotId());
      Map<String, String> whole = new java.util.LinkedHashMap<>(add.summary);
      int elided = 0;
      for (String key : InlineDeltaCodec.DERIVED_ORDER) {
        whole.put(key, head.summary().get(key));
        elided += fieldBytes(key, head.summary().get(key));
      }
      List<InlineDeltaCodec.DeltaUpdate> stated = new ArrayList<>(delta.updates);
      stated.set(stated.indexOf(add), new InlineDeltaCodec.AddSnapshotUpdate(
          add.snapshotId, add.manifestListSuffix, whole, true, List.of(),
          add.inheritsParentExtra, add.droppedExtra, add.timestampDeltaMs, add.schemaId,
          add.addedRows, add.parentSnapshotId, add.firstRowId, add.keyId, add.footprint));
      byte[] sent = InlineDeltaCodec.encodeDelta(delta.updates, delta.lastUpdatedMillis);
      byte[] all = InlineDeltaCodec.encodeDelta(stated, delta.lastUpdatedMillis);
      assertThat(elided).as("six totals and two manifest counts, all small").isEqualTo(18);
      assertThat(all.length - sent.length).isEqualTo(elided);
    }

    /**
     * A snapshot staged on a branch the table lacks counts its totals from 0 (Iceberg's {@code
     * SnapshotProducer.summary}: the branch has no head), on main's head as its parent. Its record
     * moves no branch, and replay would count them from the parent: it states those that differ.
     */
    @Test
    void aSnapshotStagedOnABranchTheTableLacksStatesItsTotals() throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND_ML);
      Table table = create(catalog);
      table.newFastAppend().appendFile(dataFile("f1")).commit();
      table.newFastAppend().appendFile(dataFile("f2")).commit();
      long main = table.currentSnapshot().snapshotId();
      table.newAppend().appendFile(dataFile("f3")).toBranch("audit").stageOnly().commit();
      table.refresh();
      org.apache.iceberg.Snapshot staged = null;
      for (org.apache.iceberg.Snapshot snapshot : table.snapshots()) {
        staged = snapshot;
      }
      assertThat(staged.parentId()).isEqualTo(main);
      assertThat(table.refs()).doesNotContainKey("audit");
      assertThat(staged.summary()).containsEntry("total-records", "1");

      InlineDeltaCodec.AddSnapshotUpdate add = sent(io, staged.snapshotId());
      assertThat(statedCounts(add))
          .as("the totals that differ from main's head's plus what it adds")
          .isEqualTo(Map.of(
              "total-records", "1", "total-data-files", "1", "total-files-size", "10"));
      assertThat(add.absentCounts).isEmpty();
      assertReadsBack(LocalCatalogMode.APPEND_ML, io, table);
    }

    /**
     * A snapshot whose parent's summary has no totals has none (Iceberg's {@code updateTotal}
     * counts from the parent's), and replay derives none: its record says nothing of them. One that
     * lacks totals and manifest counts its parent has them for names each absent. Both by snapshots
     * no producer made: a summary of its operation alone.
     */
    @Test
    void aSummaryWithoutTotals() throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND_ML);
      Table table = create(catalog);
      table.newFastAppend().appendFile(dataFile("f1")).commit();
      commitSnapshot(table, bare(table, 101L));

      InlineDeltaCodec.AddSnapshotUpdate add = sent(io, 101L);
      assertThat(statedCounts(add)).isEmpty();
      assertThat(add.absentCounts)
          .as("each count its parent's summary and its list would give it")
          .isEqualTo(InlineDeltaCodec.DERIVED_ORDER);

      // a producer's append on it: its parent has no totals, so neither has it
      table.newFastAppend().appendFile(dataFile("f2")).commit();
      org.apache.iceberg.Snapshot child = table.currentSnapshot();
      assertThat(child.summary()).doesNotContainKey("total-records")
          .containsEntry("manifests-created", "1").containsEntry("manifests-kept", "1");
      InlineDeltaCodec.AddSnapshotUpdate sentChild = sent(io, child.snapshotId());
      assertThat(statedCounts(sentChild)).isEmpty();
      assertThat(sentChild.absentCounts).isEmpty();

      assertReadsBack(LocalCatalogMode.APPEND_ML, io, table);
      for (String key : InlineDeltaCodec.DERIVED_ORDER) {
        assertThat(mode(io).loadTable(id).snapshot(101L).summary()).doesNotContainKey(key);
      }
    }

    private LogCatalog mode(InMemoryAtomicFileIO io) {
      return LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", Map.of());
    }

    /**
     * A snapshot whose list is a file has its manifest counts stated, as any count: replay derives
     * them only from an inline list. Its totals it leaves to replay.
     */
    @Test
    void aSnapshotWithAListFileStatesItsManifestCounts() throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(io, LocalCatalogMode.APPEND_TM);
      Table table = create(catalog);
      table.newFastAppend().appendFile(dataFile("f1")).commit();
      table.newFastAppend().appendFile(dataFile("f2")).commit();
      org.apache.iceberg.Snapshot head = table.currentSnapshot();
      assertThat(head.manifestListLocation()).doesNotStartWith("inline:");

      InlineDeltaCodec.AddSnapshotUpdate add = sent(io, head.snapshotId());
      assertThat(add.manifestListSuffix).isNotEmpty();
      assertThat(statedCounts(add))
          .isEqualTo(Map.of("manifests-created", "1", "manifests-kept", "1"));
      assertThat(add.absentCounts).isEmpty();
      assertReadsBack(LocalCatalogMode.APPEND_TM, io, table);
    }

    /**
     * A record admitted on a table changed since its writer read it leaves out the counts replay
     * derives on its base, and replay counts them where it lands: its totals from the branch's head
     * there, its manifest counts on the list it lands with, as Iceberg's retry would.
     */
    @Test
    void aMergedRecordCountsThemWhereItLands() throws IOException {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      // unpaged, so the race seals no block of w0's parent's (TheManifestCountsOfAMergedSnapshot)
      Map<String, String> properties = Map.of(LogCatalogProperties.COMMIT_REFRESH, "never",
          LogCatalogProperties.SNAPSHOT_BLOCK, "0");
      LogCatalog w0 = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);
      Table t0 = create(w0);
      t0.newFastAppend().appendFile(dataFile("f1")).commit();
      LogCatalog w1 = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c", properties);
      Table t1 = w1.loadTable(id);
      t1.newFastAppend().appendFile(dataFile("f2")).commit();
      t1.newFastAppend().appendFile(dataFile("f3")).commit();
      long head = t1.currentSnapshot().snapshotId();

      t0.newFastAppend().appendFile(dataFile("f4")).commit();

      assertThat(w0.log().counts().conflicts()).as("w0's record was merged").isZero();
      org.apache.iceberg.Snapshot merged = mode(io).loadTable(id).currentSnapshot();
      assertThat(merged.parentId()).isEqualTo(head);
      InlineDeltaCodec.AddSnapshotUpdate add = sent(io, merged.snapshotId());
      assertThat(add.parentSnapshotId).as("its writer's parent").isNotEqualTo(head);
      assertThat(statedCounts(add)).isEmpty();
      assertThat(add.absentCounts).isEmpty();
      assertThat(merged.summary())
          .containsEntry("total-records", "4")
          .containsEntry("total-data-files", "4")
          .containsEntry("total-files-size", "40")
          .containsEntry("total-delete-files", "0")
          .containsEntry("manifests-created", "1")
          .containsEntry("manifests-kept", "3");
      assertReadsBack(LocalCatalogMode.APPEND_ML, io, t1);
    }

    /** Commits {@code add} by hand as table {@code id}'s next snapshot on main, from its head. */
    private void commitByHand(InMemoryAtomicFileIO io, org.apache.iceberg.TableMetadata base,
        InlineDeltaCodec.AddSnapshotUpdate add) {
      CatalogLog log = CatalogTestSupport.log(io, CATALOG);
      Replica<CatalogState> read = log.read();
      byte[] delta = InlineDeltaCodec.encodeDelta(
          List.of(add, new InlineDeltaCodec.SetSnapshotRefUpdate("main", add.snapshotId, "branch",
              0, 0L, 0L)),
          base.lastUpdatedMillis() + 1, base);
      new CatalogMutation(read).updateTableInlineDelta(id, delta).commit(log);
    }

    /** Commits {@code bare}, a snapshot no producer made, as main's next on {@code table}. */
    private void commitSnapshot(Table table, org.apache.iceberg.Snapshot bare) {
      org.apache.iceberg.TableOperations ops =
          ((org.apache.iceberg.HasTableOperations) table).operations();
      org.apache.iceberg.TableMetadata current = ops.current();
      ops.commit(current,
          org.apache.iceberg.TableMetadata.buildFrom(current).setBranchSnapshot(bare, "main")
              .build());
      table.refresh();
    }

    /** A snapshot on main's head of {@code table}: a summary of its operation, the head's list. */
    private org.apache.iceberg.Snapshot bare(Table table, long snapshotId) {
      org.apache.iceberg.TableMetadata current =
          ((org.apache.iceberg.HasTableOperations) table).operations().current();
      org.apache.iceberg.Snapshot head = current.currentSnapshot();
      return new org.apache.iceberg.InlineSnapshot(
          current.lastSequenceNumber() + 1, snapshotId, head.snapshotId(),
          head.timestampMillis() + 1, "append", Map.of("operation", "append"),
          current.currentSchemaId(), null, null, null, head.allManifests(table.io()));
    }

    /**
     * {@code summary}, of a snapshot {@code 33} by hand on main's head, naming {@code absent},
     * committed as a record no writer sends: its outcome is unknown, and every read of the catalog
     * fails on the record, saying {@code why}.
     */
    private void unreadable(InMemoryAtomicFileIO io, Table table, Map<String, String> summary,
        List<String> absent, String why) {
      org.apache.iceberg.TableMetadata base =
          ((org.apache.iceberg.HasTableOperations) table).operations().current();
      InlineDeltaCodec.AddSnapshotUpdate add = new InlineDeltaCodec.AddSnapshotUpdate(
          33L, "", summary, true, absent, false, List.of(), 0L, null, null,
          base.currentSnapshot().snapshotId(), null, null, null);
      assertThatThrownBy(() -> commitByHand(io, base, add))
          .isInstanceOf(CommitStateUnknownException.class)
          .hasRootCauseInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasStackTraceContaining(why);
      assertThatThrownBy(() -> mode(io).loadTable(id))
          .hasRootCauseInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasStackTraceContaining(why);
    }

    /** A record stating a count as replay derives it on the record's base fails the read. */
    @Test
    void aCountStatedAsReplayDerivesItFailsTheRead() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Table table = create(catalog(io, LocalCatalogMode.APPEND_ML));
      table.newFastAppend().appendFile(dataFile("f1")).commit();
      // the head's total, for a snapshot that adds and removes nothing
      unreadable(io, table, Map.of("operation", "append", "total-records", "1"), List.of(),
          "states total-records 1, which replay derives on its base");
    }

    /** A record naming absent a total replay derives none of on its base fails the read. */
    @Test
    void aTotalNamedAbsentThatReplayDerivesNoneOfFailsTheRead() {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Table table = create(catalog(io, LocalCatalogMode.APPEND_ML));
      table.newFastAppend().appendFile(dataFile("f1")).commit();
      commitSnapshot(table, bare(table, 32L));
      unreadable(io, table, Map.of("operation", "append"), List.of("total-records"),
          "names total-records absent, which replay derives none of on its base");
    }

    /** {@code absent_counts} no writer sends fails the read as the record decodes. */
    @Test
    void absentCountsNoWriterSendsFailTheRead() {
      Map<String, String> append = Map.of("operation", "append");
      Map<String, String> withTotal = Map.of("operation", "append", "total-records", "3");
      Object[][] cases = {
        {"", append, List.of("added-data-files"), "which is no count replay derives"},
        {"", append, List.of("total-records", "total-data-files"), "twice or out of order"},
        {"", append, List.of("total-records", "total-records"), "twice or out of order"},
        {"", withTotal, List.of("total-records"), "which the summary states"},
        {"snap-1.avro", append, List.of("manifests-kept"), "whose list is a file"},
      };
      for (Object[] c : cases) {
        @SuppressWarnings("unchecked")
        InlineDeltaCodec.AddSnapshotUpdate add = new InlineDeltaCodec.AddSnapshotUpdate(
            33L, (String) c[0], (Map<String, String>) c[1], true, (List<String>) c[2], false,
            List.of(), 0L, null, null, null, null, null, null);
        byte[] bytes = InlineDeltaCodec.encodeDelta(List.of(add), 1L);
        assertThatThrownBy(() -> InlineDeltaCodec.decodeDelta(bytes))
            .as("%s", c[2])
            .isInstanceOf(ProtoCodec.UndefinedValueException.class)
            .hasMessageContaining((String) c[3]);
      }
    }
  }

  /**
   * A catalog transaction's append to an inline table that left inline storage (a pointer writer's
   * commit, or an inline writer's update over its inline limit: a metadata file) and came back (an
   * inline writer's commit, full metadata) since the transaction loaded it. Every conflict encoding
   * stamps every concern on a record that takes a table out of inline storage or brings it back
   * (under {@code lamport}, the version), so the transaction's delta from the version it loaded is
   * rejected wherever it lands. Its commit stages on its catalog's newest read: where that read
   * holds the table as the pointer table (its catalog loaded the table in between, or moved it out
   * itself), the update is no delta there (LogCatalog.stageJudged), and fails, checked by its
   * requirements and pinned to the version it read, before it sends a record; where it holds the
   * version the transaction loaded, the record is sent and rejected. The fault fuzzer's progress
   * rule took the first for a delta the catalog refused unsent, judging the table by its inline
   * versions at the load and after the commit alone (rounds p60-s-1, faultA1.2: a pointer writer's
   * commits; p60b-s-2, faultA1.1: the transaction's own catalog's upgrade, over its limit). Without
   * the eviction (the same property changes by inline writers), the append lands under every
   * encoding but {@code lamport}.
   */
  @Nested
  class ATransactionAppendToATableThatLeftInlineStorage {
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");

    /** Who changes the table first, after the transaction loaded it. */
    private enum First {
      /** An inline writer, which keeps it inline. */
      INLINE,
      /** A pointer writer, which takes it out of inline storage. */
      POINTER,
      /** The transaction's own catalog, with an update over its inline limit: a metadata file. */
      OWN_OVERSIZED
    }

    /**
     * The transaction's outcome, and whether it sent a record: its append, after {@code first}
     * set a property and an inline writer set another; {@code readBetween}: the transaction's
     * catalog loads the table between the two.
     */
    private String outcome(String encoding, First first, boolean readBetween) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      Map<String, String> props = Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding);
      LogCatalog w0 = LocalCatalogMode.CAS_TM.catalog(io, WAREHOUSE, "c",
          Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding,
              FileIOCatalog.INLINE_MAX_UPDATE_SIZE, "2048"));
      w0.createNamespace(ns);
      w0.createTable(t, SCHEMA).newFastAppend().appendFile(dataFile("f0")).commit();
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asCatalog().loadTable(t).newFastAppend().appendFile(dataFile("f1")).commit();

      if (first == First.OWN_OVERSIZED) {
        w0.loadTable(t).updateProperties().set("p", bigValue(4096)).commit();
      } else {
        (first == First.POINTER ? LocalCatalogMode.APPEND : LocalCatalogMode.CAS_TM)
            .catalog(io, WAREHOUSE, "c", props)
            .loadTable(t).updateProperties().set("p", "v").commit();
      }
      LogCatalog reader = LocalCatalogMode.CAS_TM.catalog(io, WAREHOUSE, "c", props);
      assertThat(LogCatalog.inlineVersion(location(reader)) == null)
          .isEqualTo(first != First.INLINE);
      if (readBetween) {
        w0.loadTable(t);
      }
      LogCatalog second = LocalCatalogMode.CAS_TM.catalog(io, WAREHOUSE, "c", props);
      second.loadTable(t).updateProperties().set("q", "v").commit();
      assertThat(LogCatalog.inlineVersion(location(second))).isNotNull();

      CatalogLog.CommitCounts counts = w0.log().counts();
      long sentBefore = counts.committed() + counts.conflicts();
      String outcome;
      try {
        txn.commitTransaction();
        outcome = "committed";
      } catch (CommitFailedException e) {
        outcome = "rejected";
      }
      long sent = counts.committed() + counts.conflicts() - sentBefore;
      List<String> files = dataFiles(LocalCatalogMode.CAS_TM.catalog(io, WAREHOUSE, "c", props)
          .loadTable(t));
      assertThat(files).as("%s: its append", outcome)
          .isEqualTo(outcome.equals("committed")
              ? List.of("mem:///data/f0.parquet", "mem:///data/f1.parquet")
              : List.of("mem:///data/f0.parquet"));
      return outcome + ", sent " + sent;
    }

    private String location(LogCatalog catalog) {
      return ((org.apache.iceberg.HasTableOperations) catalog.loadTable(t)).operations().current()
          .metadataFileLocation();
    }

    @ParameterizedTest
    @ValueSource(strings = {"lamport", "lamport-minus-properties", "concern-vector",
        "blind-append", "partition-vector", "manifest-window"})
    void isRejectedWhereverItLands(String encoding) {
      assertThat(outcome(encoding, First.POINTER, true)).as("staged on the pointer table")
          .isEqualTo("rejected, sent 0");
      assertThat(outcome(encoding, First.OWN_OVERSIZED, false))
          .as("staged on the pointer table its own catalog committed")
          .isEqualTo("rejected, sent 0");
      assertThat(outcome(encoding, First.POINTER, false)).as("staged on the version it loaded")
          .isEqualTo("rejected, sent 1");
      // the control: the same property changes by inline writers, which every encoding but
      // lamport lets an append pass
      assertThat(outcome(encoding, First.INLINE, true)).as("no eviction")
          .isEqualTo(encoding.equals("lamport") ? "rejected, sent 1" : "committed, sent 1");
    }
  }

  /**
   * A namespace's property changes merge by key (docs/SPEC.md "Property Changes"). w3 (Polaris'
   * read and update workload) at 10 times its rate kept writers asleep in retry backoff on
   * namespace property sets (997 thread-seconds over 120 s, catalog-bench hs0-w3m-96), and 7% of
   * them failed outright: a set read the version of the namespace's properties, which every other
   * set or removal moved. By key ({@code fileio.catalog.property.merge}), a set or removal reads
   * only that its namespace exists, and applies where it lands; two of one key apply in log order.
   * Versioned, the default, it reads the version of the namespace's properties still.
   */
  @Nested
  class PropertyChangesOfANamespaceRacing {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace ns = Namespace.of("ns");

    /** A writer whose property changes apply by key. */
    private LogCatalog writer(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c",
          Map.of(LogCatalogProperties.PROPERTY_MERGE, "true"));
    }

    /** A writer whose property changes are versioned, the default. */
    private LogCatalog versionedWriter(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c", Map.of());
    }

    /**
     * A versioned writer's change staged before another writer's change of another key since, of
     * either form, conflicts; a change by key staged before a versioned one since lands.
     */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG", "KAFLOG"})
    void aVersionedChangeConflictsWithAnyChangeSince(LocalCatalogMode mode) {
      LogCatalog byKey = writer(mode);
      LogCatalog versioned = versionedWriter(mode);
      byKey.createNamespace(ns, Map.of("k0", "v0"));
      Replica<CatalogState> readByKey = byKey.log().read();
      Replica<CatalogState> readVersioned = versioned.log().read();

      change(byKey, readByKey, Map.of("k1", "by key"));
      assertThatThrownBy(() -> new CatalogMutation(readVersioned)
              .updateProperties(ns, Map.of("k2", "versioned")).commit(versioned.log()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(versioned.log().counts().conflictReasons())
          .containsOnlyKeys("namespace: properties");

      Replica<CatalogState> again = versioned.log().read();
      Replica<CatalogState> stale = byKey.log().read();
      new CatalogMutation(again).updateProperties(ns, Map.of("k2", "versioned"))
          .commit(versioned.log());
      change(byKey, stale, Map.of("k3", "by key"));
      assertThat(byKey.log().counts().conflicts()).isZero();
      assertThat(versionedWriter(mode).loadNamespaceMetadata(ns)).containsEntry("k1", "by key")
          .containsEntry("k2", "versioned").containsEntry("k3", "by key");
    }

    /**
     * {@code w}'s change by key of {@code ns}'s properties ({@code null} removes), staged on {@code
     * read}.
     */
    private void change(LogCatalog w, Replica<CatalogState> read, Map<String, String> properties) {
      new CatalogMutation(read, CatalogMutation.CreateCondition.NAME, true)
          .updateProperties(ns, properties).commit(w.log());
    }

    private static Map<String, String> removal(String key) {
      Map<String, String> removed = new HashMap<>();
      removed.put(key, null);
      return removed;
    }

    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG", "KAFLOG"})
    void twoWritersChangesOfDifferentKeysBothLand(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns, Map.of("k0", "v0"));
      Replica<CatalogState> read0 = w0.log().read();
      Replica<CatalogState> read1 = w1.log().read();

      change(w1, read1, Map.of("k1", "w1"));
      change(w0, read0, removal("k0"));
      change(w0, read0, Map.of("k2", "w0"));

      assertThat(w0.log().counts().conflicts()).isZero();
      assertThat(writer(mode).loadNamespaceMetadata(ns))
          .doesNotContainKey("k0").containsEntry("k1", "w1").containsEntry("k2", "w0");
    }

    @ParameterizedTest
    @EnumSource(names = {"CAS", "APPEND", "MEMLOG", "AZLOG", "KAFLOG"})
    void twoWritersChangesOfOneKeyApplyInLogOrder(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns, Map.of("k", "v0"));
      Replica<CatalogState> read0 = w0.log().read();
      Replica<CatalogState> read1 = w1.log().read();

      change(w0, read0, Map.of("k", "w0"));
      change(w1, read1, Map.of("k", "w1"));
      assertThat(writer(mode).loadNamespaceMetadata(ns)).containsEntry("k", "w1");

      Replica<CatalogState> again0 = w0.log().read();
      Replica<CatalogState> again1 = w1.log().read();
      change(w1, again1, removal("k"));
      change(w0, again0, Map.of("k", "w0"));
      assertThat(writer(mode).loadNamespaceMetadata(ns)).containsEntry("k", "w0");
      assertThat(w0.log().counts().conflicts() + w1.log().counts().conflicts()).isZero();
    }

    /** The one change a property change still loses to: its namespace's drop. */
    @ParameterizedTest
    @EnumSource(names = {"CAS", "MEMLOG"})
    void aChangeOfANamespaceDroppedSinceIsRejected(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      w0.createNamespace(ns);
      Replica<CatalogState> read0 = w0.log().read();
      w1.dropNamespace(ns);
      w1.createNamespace(ns); // another namespace of the name, with another id

      assertThatThrownBy(() -> change(w0, read0, Map.of("k", "w0")))
          .isInstanceOf(CommitFailedException.class);
      assertThat(w0.log().counts().conflictReasons()).containsOnlyKeys("namespace: gone");
      assertThat(writer(mode).loadNamespaceMetadata(ns)).doesNotContainKey("k");
    }
  }

  /** The inline modes and the merging encodings {@link PropertyChangesOfATableRacing} runs in. */
  static java.util.stream.Stream<Arguments> inlinePropertyRaces() {
    return java.util.stream.Stream.of("APPEND_TM", "APPEND_ML", "CAS_TM", "MEMLOG_ML", "AZLOG_TM")
        .flatMap(mode -> java.util.stream.Stream.of(
                "lamport-minus-properties", "concern-vector", "partition-vector")
            .map(encoding -> Arguments.of(LocalCatalogMode.valueOf(mode), encoding)));
  }

  /**
   * An inline table's changes of its properties alone merge by key (docs/SPEC.md "Property
   * Changes"): under every encoding but lamport, a change staged on a version another writer's
   * property change has passed lands there, applying its keys, two changes of one key in log
   * order. Under concern-vector and the encodings built on it such a change read the properties
   * concern, which every property change moved; under lamport-minus-properties it had the Lamport
   * witness. w3 at 10 times its rate spent 213 thread-seconds over 120 s in retry backoff on table
   * property sets (catalog-bench hs0-w3m-96). It still reads the table itself, which a rename
   * moves, and a pointer table's change carries the whole table. So by key ({@code
   * fileio.catalog.property.merge}); a versioned change, the default, reads the properties still.
   */
  @Nested
  class PropertyChangesOfATableRacing {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier t = TableIdentifier.of(ns, "t");

    /** A writer whose property changes apply by key. */
    private LogCatalog writer(LocalCatalogMode mode, String encoding) {
      return mode.catalog(io, "mem:///warehouse", "c", Map.of(
          LogCatalogProperties.CONFLICT_ENCODING, encoding,
          LogCatalogProperties.PROPERTY_MERGE, "true"));
    }

    /** A handle to {@code t} that stages its commits on the read it loaded the table from. */
    private org.apache.iceberg.TableOperations handle(LogCatalog w) {
      return ((org.apache.iceberg.HasTableOperations) w.loadTable(t)).operations();
    }

    /**
     * A versioned writer's change conflicts with another writer's change of another key since,
     * which a change by key lands past.
     */
    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#inlinePropertyRaces")
    void aVersionedChangeConflictsWithAnotherSince(LocalCatalogMode mode, String encoding) {
      LogCatalog byKey = writer(mode, encoding);
      LogCatalog versioned = mode.catalog(io, "mem:///warehouse", "c",
          Map.of(LogCatalogProperties.CONFLICT_ENCODING, encoding));
      byKey.createNamespace(ns);
      byKey.buildTable(t, SCHEMA).withProperty("k0", "v0").create();
      org.apache.iceberg.TableOperations stale = handle(versioned);
      org.apache.iceberg.TableOperations staleByKey = handle(byKey);

      change(handle(byKey), Map.of("k1", "by key"), Set.of());
      assertThatThrownBy(() -> change(stale, Map.of("k2", "versioned"), Set.of()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(versioned.log().counts().conflictReasons()).containsOnlyKeys(
          encoding.equals(LamportMinusPropertiesEncoding.NAME)
              ? "whole: touches properties" : "concern: properties");
      change(staleByKey, Map.of("k3", "by key"), Set.of());
      assertThat(properties(mode, encoding)).containsEntry("k1", "by key")
          .containsEntry("k3", "by key").doesNotContainKey("k2");
    }

    /** Commits {@code sets} and {@code removals} through {@code ops}, on the table it holds. */
    private void change(org.apache.iceberg.TableOperations ops, Map<String, String> sets,
        Set<String> removals) {
      org.apache.iceberg.TableMetadata base = ops.current();
      Map<String, String> next = new HashMap<>(base.properties());
      next.keySet().removeAll(removals);
      next.putAll(sets);
      ops.commit(base, base.replaceProperties(next));
    }

    private Map<String, String> properties(LocalCatalogMode mode, String encoding) {
      return writer(mode, encoding).loadTable(t).properties();
    }

    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#inlinePropertyRaces")
    void twoWritersChangesOfDifferentKeysBothLand(LocalCatalogMode mode, String encoding) {
      LogCatalog w0 = writer(mode, encoding);
      LogCatalog w1 = writer(mode, encoding);
      w0.createNamespace(ns);
      w0.buildTable(t, SCHEMA).withProperty("k0", "v0").create();
      org.apache.iceberg.TableOperations ops0 = handle(w0);
      org.apache.iceberg.TableOperations ops1 = handle(w1);

      change(ops1, Map.of("k1", "w1"), Set.of());
      change(ops0, Map.of("k2", "w0"), Set.of("k0"));

      assertThat(w0.log().counts().conflicts()).isZero();
      assertThat(properties(mode, encoding))
          .doesNotContainKey("k0").containsEntry("k1", "w1").containsEntry("k2", "w0");
    }

    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#inlinePropertyRaces")
    void twoWritersChangesOfOneKeyApplyInLogOrder(LocalCatalogMode mode, String encoding) {
      LogCatalog w0 = writer(mode, encoding);
      LogCatalog w1 = writer(mode, encoding);
      w0.createNamespace(ns);
      w0.buildTable(t, SCHEMA).withProperty("k", "v0").create();
      org.apache.iceberg.TableOperations ops0 = handle(w0);
      org.apache.iceberg.TableOperations ops1 = handle(w1);

      change(ops0, Map.of("k", "w0"), Set.of());
      change(ops1, Map.of("k", "w1"), Set.of());
      assertThat(properties(mode, encoding)).containsEntry("k", "w1");

      org.apache.iceberg.TableOperations again0 = handle(w0);
      org.apache.iceberg.TableOperations again1 = handle(w1);
      change(again1, Map.of(), Set.of("k"));
      change(again0, Map.of("k", "w0"), Set.of());
      assertThat(properties(mode, encoding)).containsEntry("k", "w0");
      assertThat(w0.log().counts().conflicts() + w1.log().counts().conflicts()).isZero();
    }

    /** Under lamport, the strict arm, it still conflicts on the table's version. */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "APPEND_ML"})
    void underLamportItConflicts(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode, "lamport");
      LogCatalog w1 = writer(mode, "lamport");
      w0.createNamespace(ns);
      w0.createTable(t, SCHEMA);
      org.apache.iceberg.TableOperations ops0 = handle(w0);
      change(handle(w1), Map.of("k1", "w1"), Set.of());

      assertThatThrownBy(() -> change(ops0, Map.of("k2", "w0"), Set.of()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(w0.log().counts().conflictReasons()).containsOnlyKeys("whole: lamport");
    }

    /**
     * A handle to the table's old name does not commit to the renamed table: the change reads the
     * table itself, which a rename moves, as Iceberg's retry would find no table of its name.
     */
    @ParameterizedTest
    @MethodSource("org.apache.iceberg.io.TestCatalogRegressions#inlinePropertyRaces")
    void aRenameSinceRejectsIt(LocalCatalogMode mode, String encoding) {
      LogCatalog w0 = writer(mode, encoding);
      LogCatalog w1 = writer(mode, encoding);
      w0.createNamespace(ns);
      w0.createTable(t, SCHEMA);
      org.apache.iceberg.TableOperations ops0 = handle(w0);
      TableIdentifier renamed = TableIdentifier.of(ns, "u");
      w1.renameTable(t, renamed);

      assertThatThrownBy(() -> change(ops0, Map.of("k", "w0"), Set.of()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(writer(mode, encoding).loadTable(renamed).properties()).doesNotContainKey("k");
    }
  }

  /**
   * An inline view's changes of its properties alone merge by key (docs/SPEC.md "Property
   * Changes"; VIEWS.md V13): a change staged on a version another writer has passed since lands
   * there, applying its keys, two changes of one key in log order. A view's update carried its
   * whole metadata and applied only on the version its writer read, so two writers' property sets
   * of one view landed one at a time: w3 at 10 times its rate spent 5,731 thread-seconds over 120
   * s in Iceberg's view commit retries, and 19% of its view property updates failed (catalog-bench
   * hs0-w3m-96). A view renamed, or moved to a metadata file, since still rejects it. So by key
   * ({@code fileio.catalog.property.merge}); a versioned change, the default, applies only on the
   * version read, as a whole update does, though it too carries the keys alone.
   */
  @Nested
  class PropertyChangesOfAViewRacing {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final Namespace ns = Namespace.of("ns");
    private final TableIdentifier v = TableIdentifier.of(ns, "v");

    /** A writer whose property changes apply by key. */
    private LogCatalog writer(LocalCatalogMode mode) {
      return mode.catalog(io, "mem:///warehouse", "c",
          Map.of(LogCatalogProperties.PROPERTY_MERGE, "true"));
    }

    /**
     * A versioned writer's change, which carries the keys alone, conflicts with another writer's
     * change since, of either form ({@code view: version}); a change by key lands past it.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "MEMLOG_TM", "AZLOG_TM"})
    void aVersionedChangeConflictsWithAnotherSince(LocalCatalogMode mode) {
      LogCatalog byKey = writer(mode);
      LogCatalog versioned = mode.catalog(io, "mem:///warehouse", "c", Map.of());
      create(byKey);
      org.apache.iceberg.view.ViewOperations stale = handle(versioned);
      org.apache.iceberg.view.ViewOperations staleByKey = handle(byKey);

      change(handle(byKey), Map.of("k1", "by key"), Set.of());
      assertThatThrownBy(() -> change(stale, Map.of("k2", "versioned"), Set.of()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(versioned.log().counts().conflictReasons()).containsOnlyKeys("view: version");
      change(handle(versioned), Map.of("k2", "versioned"), Set.of());
      change(staleByKey, Map.of("k3", "by key"), Set.of());
      assertThat(writer(mode).loadView(v).properties()).containsEntry("k1", "by key")
          .containsEntry("k2", "versioned").containsEntry("k3", "by key");
    }

    private void create(LogCatalog w) {
      w.createNamespace(ns);
      w.buildView(v).withSchema(SCHEMA).withDefaultNamespace(ns)
          .withQuery("spark", "select 1").withProperty("k0", "v0").create();
    }

    /** A handle to {@code v} that stages its commits on the read it loaded the view from. */
    private org.apache.iceberg.view.ViewOperations handle(LogCatalog w) {
      return ((org.apache.iceberg.view.BaseView) w.loadView(v)).operations();
    }

    /** Commits {@code sets} and {@code removals} through {@code ops}, on the view it holds. */
    private void change(org.apache.iceberg.view.ViewOperations ops, Map<String, String> sets,
        Set<String> removals) {
      org.apache.iceberg.view.ViewMetadata base = ops.current();
      ops.commit(base, org.apache.iceberg.view.ViewMetadata.buildFrom(base)
          .setProperties(sets).removeProperties(removals).build());
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "CAS_ML", "MEMLOG_TM", "AZLOG_TM", "KAFLOG_ML"})
    void twoWritersChangesOfDifferentKeysBothLand(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      create(w0);
      org.apache.iceberg.view.ViewOperations ops0 = handle(w0);
      org.apache.iceberg.view.ViewOperations ops1 = handle(w1);

      change(ops1, Map.of("k1", "w1"), Set.of());
      change(ops0, Map.of("k2", "w0"), Set.of("k0"));

      assertThat(w0.log().counts().conflicts()).isZero();
      assertThat(writer(mode).loadView(v).properties())
          .doesNotContainKey("k0").containsEntry("k1", "w1").containsEntry("k2", "w0");
      // the change's own handle loads the view the record made
      assertThat(ops0.current().properties()).containsEntry("k1", "w1");
    }

    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "MEMLOG_TM", "AZLOG_TM"})
    void twoWritersChangesOfOneKeyApplyInLogOrder(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      create(w0);
      org.apache.iceberg.view.ViewOperations ops0 = handle(w0);
      org.apache.iceberg.view.ViewOperations ops1 = handle(w1);

      change(ops0, Map.of("k", "w0"), Set.of());
      change(ops1, Map.of("k", "w1"), Set.of());
      assertThat(writer(mode).loadView(v).properties()).containsEntry("k", "w1");

      org.apache.iceberg.view.ViewOperations again0 = handle(w0);
      org.apache.iceberg.view.ViewOperations again1 = handle(w1);
      change(again1, Map.of(), Set.of("k"));
      change(again0, Map.of("k", "w0"), Set.of());
      assertThat(writer(mode).loadView(v).properties()).containsEntry("k", "w0");
      assertThat(w0.log().counts().conflicts() + w1.log().counts().conflicts()).isZero();
    }

    /** A change read before a replace lands past it, on the replaced view. */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "MEMLOG_TM"})
    void itLandsPastAReplace(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      create(w0);
      org.apache.iceberg.view.ViewOperations ops0 = handle(w0);
      w1.loadView(v).replaceVersion().withSchema(SCHEMA).withDefaultNamespace(ns)
          .withQuery("spark", "select 2").commit();

      change(ops0, Map.of("k", "w0"), Set.of());

      org.apache.iceberg.view.View now = writer(mode).loadView(v);
      assertThat(now.properties()).containsEntry("k", "w0");
      assertThat(((org.apache.iceberg.view.SQLViewRepresentation)
              now.currentVersion().representations().get(0)).sql())
          .isEqualTo("select 2");
    }

    /**
     * A handle to the view's old name does not commit to the renamed view, as Iceberg's retry
     * would find no view of its name; nor to a view another writer moved to a metadata file, or
     * moved there and back, which replay holds no metadata of to change.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "MEMLOG_TM"})
    void aRenameOrAMoveSinceRejectsIt(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      LogCatalog pointer = writer(mode == LocalCatalogMode.APPEND_TM
          ? LocalCatalogMode.APPEND : LocalCatalogMode.MEMLOG);
      create(w0);
      org.apache.iceberg.view.ViewOperations beforeRename = handle(w0);
      TableIdentifier renamed = TableIdentifier.of(ns, "u");
      w1.renameView(v, renamed);
      assertThatThrownBy(() -> change(beforeRename, Map.of("k", "w0"), Set.of()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(writer(mode).loadView(renamed).properties()).doesNotContainKey("k");
      w1.renameView(renamed, v);

      org.apache.iceberg.view.ViewOperations beforeMove = handle(w0);
      pointer.loadView(v).updateProperties().set("p", "pointer").commit(); // to a metadata file
      assertThatThrownBy(() -> change(beforeMove, Map.of("k", "w0"), Set.of()))
          .isInstanceOf(CommitFailedException.class);

      org.apache.iceberg.view.ViewOperations inFile = handle(w0);
      w1.loadView(v).updateProperties().set("q", "inline").commit(); // back inline
      assertThatThrownBy(() -> change(inFile, Map.of("k", "w0"), Set.of()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(w0.log().counts().conflictReasons())
          .containsOnlyKeys("view: renamed or moved", "view: in a metadata file", "view: version");
      assertThat(writer(mode).loadView(v).properties()).doesNotContainKey("k");
    }

    /** A catalog transaction's change of a view's properties alone lands past another's since. */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "MEMLOG_TM", "AZLOG_TM"})
    void aTransactionsChangeLandsPastAnotherWritersSince(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      create(w0);

      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      txn.asViewCatalog().loadView(v).updateProperties().set("k2", "txn").commit();
      w1.loadView(v).updateProperties().set("k3", "w1").commit();
      txn.commitTransaction();

      assertThat(w0.log().counts().conflicts()).isZero();
      assertThat(writer(mode).loadView(v).properties())
          .containsEntry("k2", "txn").containsEntry("k3", "w1");
    }

    /**
     * A catalog transaction's other changes of an inline view (a replace, a replace with a property
     * change, a drop) go whole, and fail where another writer changed the view since the
     * transaction read it, its property change included: the transaction's record would otherwise
     * replace or drop a view it did not read.
     */
    @ParameterizedTest
    @EnumSource(names = {"APPEND_TM", "MEMLOG_TM", "AZLOG_TM"})
    void aTransactionsWholeChangeFailsWhereTheViewChangedSince(LocalCatalogMode mode) {
      LogCatalog w0 = writer(mode);
      LogCatalog w1 = writer(mode);
      create(w0);

      CatalogTransaction replace = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      replace.asViewCatalog().loadView(v).replaceVersion().withSchema(SCHEMA)
          .withDefaultNamespace(ns).withQuery("spark", "select 2").commit();
      CatalogTransaction both = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      org.apache.iceberg.view.View inBoth = both.asViewCatalog().loadView(v);
      inBoth.updateProperties().set("k2", "txn").commit();
      both.asViewCatalog().loadView(v).replaceVersion().withSchema(SCHEMA)
          .withDefaultNamespace(ns).withQuery("spark", "select 3").commit();
      CatalogTransaction drop = w0.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      drop.asViewCatalog().dropView(v);

      w1.loadView(v).updateProperties().set("k3", "w1").commit();

      assertThatThrownBy(replace::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThatThrownBy(both::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThatThrownBy(drop::commitTransaction).isInstanceOf(CommitFailedException.class);
      org.apache.iceberg.view.View now = writer(mode).loadView(v);
      assertThat(now.properties()).containsEntry("k3", "w1").doesNotContainKey("k2");
      assertThat(((org.apache.iceberg.view.SQLViewRepresentation)
              now.currentVersion().representations().get(0)).sql())
          .isEqualTo("select 1");
    }

    /** A pointer writer's change goes whole, and still applies only on the version it read. */
    @Test
    void aPointerWritersChangeConflicts() {
      LogCatalog w0 = writer(LocalCatalogMode.APPEND);
      LogCatalog w1 = writer(LocalCatalogMode.APPEND);
      create(w0);
      org.apache.iceberg.view.ViewOperations ops0 = handle(w0);
      change(handle(w1), Map.of("k1", "w1"), Set.of());

      assertThatThrownBy(() -> change(ops0, Map.of("k2", "w0"), Set.of()))
          .isInstanceOf(CommitFailedException.class);
      assertThat(w0.log().counts().conflictReasons()).containsOnlyKeys("view: version");
    }
  }


  /**
   * A paged table, ns.t (B = 2, W = 1), whose main has moved past the snapshot a catalog
   * transaction read it at: the transaction, of w0, and what it read.
   */
  private record SealedHead(
      LogCatalog w0, LogCatalog other, CatalogTransaction txn, long s0, int tblId, String page) {

    /**
     * w0, of {@code mode}, creates ns.t with one snapshot, S0, and its serializable transaction
     * stages {@code stage} on t as it loads it; another writer appends four times, which seals S0's
     * block, and compacts, storing its page; w0 loads t, so its newest read holds S0 in that page.
     */
    static SealedHead of(InMemoryAtomicFileIO io, LocalCatalogMode mode,
        java.util.function.Consumer<Table> stage) {
      TableIdentifier t = TableIdentifier.of("ns", "t");
      LogCatalog w0 = mode.catalog(io, WAREHOUSE, "c", PAGED);
      w0.createNamespace(t.namespace());
      w0.createTable(t, SCHEMA).newFastAppend().appendFile(dataFile("f0")).commit();
      long s0 = w0.loadTable(t).currentSnapshot().snapshotId();
      CatalogTransaction txn = w0.createTransaction(CatalogTransaction.IsolationLevel.SERIALIZABLE);
      stage.accept(txn.asCatalog().loadTable(t));

      LogCatalog other = mode.catalog(io, WAREHOUSE, "c", PAGED);
      for (int i = 1; i <= 4; i++) {
        other.loadTable(t).newFastAppend().appendFile(dataFile("f" + i)).commit();
      }
      compact(other);
      w0.loadTable(t);
      CatalogState newest = w0.log().newest().state();
      int tblId = newest.tableId(t);
      SnapshotPages.SealedBlock block = newest.sealedBlockOf(tblId, s0);
      assertThat(block).as("S0 sealed on w0's newest read").isNotNull();
      String page = block.pageName(tblId);
      assertThat(snapshotPages(w0, tblId)).as("its page, stored").contains(page);
      return new SealedHead(w0, other, txn, s0, tblId, page);
    }

    /**
     * The other writer rolls main back onto S0, which brings it back and drops its block, and
     * compacts and sweeps, which deletes the page that w0's newest read still names.
     */
    SealedHead rolledBackAndCollected() {
      other.loadTable(TableIdentifier.of("ns", "t")).manageSnapshots().setCurrentSnapshot(s0)
          .commit();
      compact(other);
      other.deleteOrphanPages(); // where the compaction does not delete what the commit dropped
      assertThat(snapshotPages(w0, tblId)).as("its page, collected").doesNotContain(page);
      assertThat(w0.log().newest().state().sealedBlockOf(tblId, s0))
          .as("S0 sealed on w0's newest read still").isNotNull();
      return this;
    }

    /**
     * Stores the pages of the blocks sealed since the last compaction, and deletes those its root
     * drops, on a log with checkpoints apart; one that replaces itself does at each commit.
     */
    private static void compact(LogCatalog writer) {
      try {
        writer.log().compact();
      } catch (UnsupportedOperationException e) {
        // a log that replaces itself compacted at each commit
      }
    }
  }

  /**
   * Bug 190 (unmoved ref's target brought back), from havoc soak main1im-s-1's faultB2.4: a
   * catalog transaction's update of an inline table is a delta from the version it loaded, which
   * the conflict encoding judges where it lands ({@code LogCatalog.stageJudged}), staged on the
   * newest read its catalog has. The staging brought back inline every snapshot that a ref of the
   * updated metadata targets and that read holds sealed (SNAPSHOT_PAGING.md, "Bringing a sealed
   * snapshot back"), those of the refs the delta leaves alone too: main's target as the
   * transaction read it, which the commits since sealed. A record that brings a snapshot back
   * applies only on the version it read (Bug 185 (late copy passed pool check)), so a property
   * change was rejected wherever the table had moved ({@code merge: it brings back sealed
   * snapshots}); where the snapshot had come back since (a rollback onto it), for its proof
   * ({@code sealed: no proof of snapshot ...}); and where the page had been collected since, the
   * staging failed reading it ("The snapshots of ... are gone"), sending no record, which the
   * fault fuzzer caught. The delta moves only the refs whose targets it changes, and its staging
   * brings back only theirs, as replay needs, and the parents of the snapshots it adds.
   */
  @Nested
  class ATransactionDeltaOnAReadWhereItsHeadIsSealed {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    private void assertLanded(LocalCatalogMode mode, long main) {
      LogCatalog reader = mode.catalog(io, WAREHOUSE, "c", PAGED);
      Table now = reader.loadTable(t);
      assertThat(now.properties()).containsEntry("k", "v");
      assertThat(now.currentSnapshot().snapshotId()).isEqualTo(main);
    }

    /** Past the commits that sealed S0, which it leaves sealed. */
    @ParameterizedTest
    @EnumSource(names = {"MEMLOG_TM", "MEMLOG_ML", "CAS_TM", "CAS_ML", "AZLOG_TM"})
    void aPropertyChangeLands(LocalCatalogMode mode) {
      SealedHead raced = SealedHead.of(io, mode,
          table -> table.updateProperties().set("k", "v").commit());
      long main = raced.other().loadTable(t).currentSnapshot().snapshotId();

      raced.txn().commitTransaction();

      assertLanded(mode, main);
      assertThat(raced.w0().log().read().state().sealedBlockOf(raced.tblId(), raced.s0()))
          .as("S0, still sealed").isNotNull();
    }

    /** The trace: past a rollback onto S0, whose page, which w0's newest read names, is gone. */
    @ParameterizedTest
    @EnumSource(names = {"MEMLOG_TM", "MEMLOG_ML", "CAS_TM", "CAS_ML", "AZLOG_TM"})
    void aPropertyChangeLandsPastARollbackOntoIt(LocalCatalogMode mode) {
      SealedHead raced = SealedHead.of(io, mode,
          table -> table.updateProperties().set("k", "v").commit()).rolledBackAndCollected();

      raced.txn().commitTransaction();

      assertLanded(mode, raced.s0());
      assertThat(raced.w0().log().counts().restaged()).isZero();
    }
  }

  /**
   * Bug 191 (collected page refused txn unsent), found with Bug 190: a catalog transaction's commit
   * stages on the newest read its catalog has, which may be older than the catalog, and reads from
   * their blocks' pages the sealed snapshots its staging brings back inline there (the parent of a
   * snapshot it adds, the target of a ref it moves). Another writer's commit since may have
   * collected such a page (a rollback onto the snapshot brings it back, and the sweep deletes the
   * page its block no longer needs): the staging failed there ("The snapshots of ... are gone", a
   * CommitFailedException), and the commit with it, sending no record, though the conflict
   * encoding judges a table update where its record lands. It now stages again on a fresh read, as
   * on one whose metadata file of a pointer table is gone (Bug 180 (txn staged on deleted
   * metadata)).
   */
  @Nested
  class ATransactionStagedOnAReadWhosePageWasCollected {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    /**
     * An append on S0, which a staging on w0's newest read brings back as its parent, is sent
     * from a fresh read, where S0 is inline, and judged where it lands: main was reset since the
     * transaction read it.
     */
    @ParameterizedTest
    @EnumSource(names = {"MEMLOG_TM", "MEMLOG_ML", "CAS_TM", "CAS_ML"})
    void anAppendIsSent(LocalCatalogMode mode) {
      SealedHead raced = SealedHead.of(io, mode,
          table -> table.newFastAppend().appendFile(dataFile("g0")).commit())
          .rolledBackAndCollected();
      CatalogLog.CommitCounts counts = raced.w0().log().counts();
      long sentBefore = counts.committed() + counts.conflicts();

      assertThatThrownBy(() -> raced.txn().commitTransaction())
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("a concurrent commit invalidated this one");

      assertThat(counts.committed() + counts.conflicts() - sentBefore).as("records sent")
          .isEqualTo(1);
      assertThat(counts.restaged()).isEqualTo(1);
      Table now = mode.catalog(io, WAREHOUSE, "c", PAGED).loadTable(t);
      assertThat(now.currentSnapshot().snapshotId()).isEqualTo(raced.s0());
      assertThat(dataFiles(now)).containsExactly("mem:///data/f0.parquet");
    }
  }

  /**
   * Bug 197 (pool unchecked on create, re-inline): a record whose manifest updates add one path
   * twice with different entries (a retried transaction's two snapshots naming one manifest at
   * different sequence numbers) is rejected where its table is inline ({@link
   * ProtoCodec#POOL_RESTATED}), but replay judged neither a create's (CreateTableInline with
   * manifest updates) nor those of a full update that brings a pointer table back inline: it
   * applied the record, pooling the later entry over the earlier, where the replay check
   * (fileio.catalog.replay.check) threw ReplayCheckError, so replay with the check and without it
   * parted. Writers send no such record (LogCatalog's restatesAManifest writes a metadata file),
   * so the records are made by hand. Replay now judges both as it judges an inline table's update.
   */
  @Nested
  class ACreateOrReinliningThatRestatesAManifest {
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final TableIdentifier id = TableIdentifier.of("ns", "t");
    private final TableIdentifier other = TableIdentifier.of("ns", "u");
    private CatalogLog log;
    private int tblId;
    private long first;
    private long second;
    private ManifestFile firstManifest;
    private ManifestFile secondManifest;
    private byte[] metadata;
    private byte codec;

    @Test
    void aCreateIsRejected() {
      tableWithTwoAppends();

      assertThatThrownBy(() -> new CatalogMutation(log.read())
              .createTableInlineWithManifests(other, metadata, codec, manifests(true))
              .commit(log))
          .isInstanceOf(CommitFailedException.class);

      assertOnlyRejection(ProtoCodec.POOL_RESTATED);
      assertThat(log.read().state().tableId(other)).isNull();
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    @Test
    void aReinliningIsRejected() {
      tableWithTwoAppends();
      // a writer that keeps metadata in files evicts the table
      catalog(io, LocalCatalogMode.APPEND).loadTable(id)
          .updateProperties().set("k", "v").commit();
      assertThat(log.read().state().isInlineTable(tblId)).isFalse();

      assertThatThrownBy(() -> new CatalogMutation(log.read())
              .updateTableInlineWithManifests(id, metadata, codec, manifests(true))
              .commit(log))
          .isInstanceOf(CommitFailedException.class);

      assertOnlyRejection(ProtoCodec.POOL_RESTATED);
      assertThat(log.read().state().isInlineTable(tblId)).isFalse();
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /** Lists that name each manifest with one entry land, a create's and a re-inlining's. */
    @Test
    void listsThatNameEachManifestOnceLand() {
      tableWithTwoAppends();
      new CatalogMutation(log.read())
          .createTableInlineWithManifests(other, metadata, codec, manifests(false))
          .commit(log);
      catalog(io, LocalCatalogMode.APPEND).loadTable(id)
          .updateProperties().set("k", "v").commit();
      new CatalogMutation(log.read())
          .updateTableInlineWithManifests(id, metadata, codec, manifests(false))
          .commit(log);

      assertThat(judged(io)).isEmpty();
      CatalogState state = log.read().state();
      assertThat(state.isInlineTable(tblId)).isTrue();
      assertThat(state.manifestPool(state.tableId(other)).get(firstManifest.path()).sequenceNumber())
          .isEqualTo(firstManifest.sequenceNumber());
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    /** Table t, inline with its lists, after two fast appends, each writing a manifest. */
    private void tableWithTwoAppends() {
      LogCatalog lists = catalog(io, LocalCatalogMode.APPEND_ML);
      lists.createNamespace(Namespace.of("ns"));
      Table table = lists.buildTable(id, SCHEMA).create();
      table.newFastAppend().appendFile(dataFile("r0")).commit();
      first = table.currentSnapshot().snapshotId();
      table.newFastAppend().appendFile(dataFile("r1")).commit();
      second = table.currentSnapshot().snapshotId();
      log = CatalogTestSupport.log(io, CATALOG);
      CatalogState state = log.read().state();
      tblId = state.tableId(id);
      metadata = state.inlineMetadata(tblId);
      codec = state.inlineMetadataCodec(tblId);
      List<String> firstList = state.snapshotManifests(tblId).get(first);
      assertThat(firstList).hasSize(1);
      firstManifest = state.manifestPool(tblId).get(firstList.get(0));
      secondManifest = state.manifestPool(tblId).get(
          state.snapshotManifests(tblId).get(second).stream()
              .filter(path -> !path.equals(firstManifest.path()))
              .findFirst()
              .orElseThrow());
    }

    /**
     * The two snapshots' lists, each adding its manifest; with {@code restating}, the second adds
     * the first's manifest instead, at the second's sequence number.
     */
    private byte[] manifests(boolean restating) {
      ManifestFile again = InlineDeltaCodec.manifestFile(firstManifest, firstManifest.path(),
          secondManifest.sequenceNumber(), secondManifest.minSequenceNumber(),
          firstManifest.firstRowId());
      assertThat(again.sequenceNumber()).isNotEqualTo(firstManifest.sequenceNumber());
      return InlineDeltaCodec.encodeDelta(List.of(
          new InlineDeltaCodec.AddManifestUpdate(first, firstManifest, "", 0),
          new InlineDeltaCodec.AddManifestUpdate(
              second, restating ? again : secondManifest, "", 0)), 0L);
    }

    private void assertOnlyRejection(String reason) {
      Map<java.util.UUID, Judged> rejected = judged(io);
      assertThat(rejected).hasSize(1);
      assertThat(rejected.values().iterator().next().reasons()).containsExactly(reason);
    }
  }

  /**
   * Bug 198 (name bound twice applied): replay verifies each action of a record on the state before
   * the record, so two actions of one record that bind one name (two creates of it, a create and a
   * rename onto it, a table's and a view's create, two creates of one namespace) each found it as
   * the state held it, and the record applied, binding the name twice: the name found one of the
   * two, and the next checkpoint, which refuses two of one name (Bug 156 (malformed checkpoint
   * accepted)), failed to decode, with no record left to skip. No writer sends one (CatalogMutation
   * refuses a create or rename onto a name it creates or renames into), so it fails the read at the
   * record, naming it. A record that frees a name and takes it, as writers send one, applies.
   */
  @Nested
  class ARecordThatBindsANameTwice {
    // db (namespace 1) at version 2, holding table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .tbl(1, 1, "t", 3, "s3://bucket/db/t/v3.metadata.json")
        .build();

    private byte[] record(ProtoCodec.Action... actions) {
      return ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(actions)));
    }

    @Test
    void twoCreatesOfATable() {
      unreadable(file, record(
          new ProtoCodec.CreateTableAction(-1, 1, 2, "u", "s3://b/u1"),
          new ProtoCodec.CreateTableAction(-2, 1, true, 0, "u", "s3://b/u2")));
      unreadable(file, record(
          new ProtoCodec.CreateTableAction(-1, 1, 2, "u", "s3://b/u1"),
          TestProtoActions.createTblInline(-2, 1, "u", 2,
              CatalogTestSupport.newInlineTable("s3://b/u2"), CatalogTestSupport.inlineTableCodec())));
    }

    @Test
    void aRenameOntoANameTheRecordCreates() {
      unreadable(file, record(
          new ProtoCodec.CreateTableAction(-1, 1, 2, "u", "s3://b/u"),
          TestProtoActions.renameTbl(1, 3, 1, 2, "u")));
      unreadable(file, record(
          TestProtoActions.renameTbl(1, 3, 1, 2, "u"),
          new ProtoCodec.CreateViewAction(-1, 1, false, 2, "u",
              TestViewActions.pointer("s3://b/u/m1.json"))));
    }

    @Test
    void aTableAndAView() {
      unreadable(file, record(
          new ProtoCodec.CreateTableAction(-1, 1, 2, "u", "s3://b/u"),
          new ProtoCodec.CreateViewAction(-1, 1, false, 2, "u",
              TestViewActions.pointer("s3://b/u/m1.json"))));
    }

    @Test
    void twoNamespaces() {
      unreadable(file, record(
          new ProtoCodec.CreateNamespaceAction(-1, 1, 2, "x"),
          new ProtoCodec.CreateNamespaceAction(-2, 1, 2, "x")));
      // under a namespace the record creates
      unreadable(file, record(
          new ProtoCodec.CreateNamespaceAction(-1, 1, 2, "x"),
          new ProtoCodec.CreateNamespaceAction(-2, -1, -1, "y"),
          new ProtoCodec.CreateNamespaceAction(-3, -1, -1, "y")));
    }

    /** A rename out of a name before a create of it, as a writer sends one, applies. */
    @Test
    void aRecordThatFreesANameAndTakesItApplies() {
      ProtoCodec.Transaction txn = new ProtoCodec.Transaction(UuidV7.newUuidV7(), List.of(
          TestProtoActions.renameTbl(1, 3, 1, 2, "w"),
          new ProtoCodec.CreateTableAction(-1, 1, 2, "t", "s3://b/t2")));
      Replica<CatalogState> after = TestProtoActions.apply(file, txn);

      assertThat(after.committed().contains(txn.id())).as("landed").isTrue();
      CatalogState state = CatalogTestSupport.replay(TestProtoActions.toFileBytes(after)).state();
      assertThat(state.tableId(TableIdentifier.of("db", "w"))).isEqualTo(1);
      assertThat(state.tableId(TableIdentifier.of("db", "t"))).isEqualTo(2);
    }
  }

  /**
   * Bug 201 (version-bound create onto taken name): a create or a rename bound by its namespace's
   * version reads that version alone, since every create, drop and rename in the namespace moves
   * it: where it holds, the name is as the record's writer read it, free. So a record bound by the
   * version it found onto a name the namespace held there, which no writer sends, verified, and
   * applied: the name came to find the new table or view, the one that held it stayed with no name
   * that finds it, and the replay check, which compares the names with the entries, failed where
   * production went on. Replay now fails the read where an action binds a name taken as it applies,
   * after the record's own actions before it: a record frees a name before it takes it, as writers
   * send one.
   */
  @Nested
  class ARecordBoundByVersionOntoATakenName {
    // db (namespace 1) at version 2, holding table t (1) at version 3
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .tbl(1, 1, "t", 3, "s3://bucket/db/t/v3.metadata.json")
        .build();

    private byte[] record(ProtoCodec.Action... actions) {
      return ProtoCodec.encodeIntention(new ProtoCodec.CatalogIntention(List.of(actions)));
    }

    @Test
    void aCreateOfATable() {
      unreadable(file, record(new ProtoCodec.CreateTableAction(-1, 1, 2, "t", "s3://b/t2")));
      unreadable(file, record(TestProtoActions.createTblInline(-1, 1, "t", 2,
          CatalogTestSupport.newInlineTable("s3://b/t2"), CatalogTestSupport.inlineTableCodec())));
    }

    @Test
    void aCreateOfAView() {
      unreadable(file, record(new ProtoCodec.CreateViewAction(-1, 1, false, 2, "t",
          TestViewActions.pointer("s3://b/t/m1.json"))));
    }

    @Test
    void aRenameOntoIt() {
      byte[] two = TestProtoActions.catalog()
          .ns(1, 0, "db", 2)
          .tbl(1, 1, "t", 3, "s3://bucket/db/t/v3.metadata.json")
          .tbl(2, 1, "u", 1, "s3://bucket/db/u/v1.metadata.json")
          .build();
      unreadable(two, record(TestProtoActions.renameTbl(2, 1, 1, 2, "t")));
    }

    @Test
    void aCreateOfANamespace() {
      byte[] nested = TestProtoActions.catalog()
          .ns(1, 0, "db", 2)
          .ns(2, 1, "x", 0)
          .build();
      unreadable(nested, record(new ProtoCodec.CreateNamespaceAction(-1, 1, 2, "x")));
    }

    /** A drop of the table before a create of its name, as a writer sends one, applies. */
    @Test
    void aRecordThatDropsTheNameFirstApplies() {
      ProtoCodec.Transaction txn = new ProtoCodec.Transaction(UuidV7.newUuidV7(), List.of(
          new ProtoCodec.DropTableAction(1, 3),
          new ProtoCodec.CreateTableAction(-1, 1, 2, "t", "s3://b/t2")));
      Replica<CatalogState> after = TestProtoActions.apply(file, txn);

      assertThat(after.committed().contains(txn.id())).as("landed").isTrue();
      CatalogState state = CatalogTestSupport.replay(TestProtoActions.toFileBytes(after)).state();
      assertThat(state.tableId(TableIdentifier.of("db", "t"))).isEqualTo(2);
    }
  }

  /**
   * Bug 199 (empty manifest removal applied): a RemoveManifest that names no manifest (an empty
   * list of indices, an empty path suffix, or neither a suffix nor an index) was decoded and
   * applied. Since a record's removals are matched in one pass (ManifestSuffixes), one of no
   * indices set its snapshot's list to the list so far, which, for a snapshot that holds none, is
   * its parent's: a snapshot whose list is a file came to hold its parent's inline list, which a
   * child of it then builds on. One of an empty suffix, or of neither form (read as the suffix
   * ""), matched every path and emptied the snapshot's list. No writer sends one
   * (attachManifestDelta names each removed manifest, by a path suffix or by an index), so replay
   * now fails the read on one, naming the record.
   */
  @Nested
  class AManifestRemovalThatNamesNoManifest {
    private static final long NEW = 35L;
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final TableIdentifier id = TableIdentifier.of("ns", "t");
    private int tblId;
    private int version;
    private long parent;
    private org.apache.iceberg.TableMetadata base;

    @Test
    void ofNoIndices() {
      byte[] file = tableWithAnInlineList();

      unreadable(file, intentionOf(update(
          new InlineDeltaCodec.RemoveManifestUpdate(NEW, new int[0]))));
    }

    @Test
    void ofAnEmptyPathSuffix() {
      byte[] file = tableWithAnInlineList();

      unreadable(file, intentionOf(update(new InlineDeltaCodec.RemoveManifestUpdate(NEW, ""))));
    }

    @Test
    void ofNeitherForm() {
      byte[] file = tableWithAnInlineList();

      unreadable(file, intentionOf(update(
          new InlineDeltaCodec.RemoveManifestUpdate(NEW, (String) null))));
    }

    /** Without it, the snapshot, whose list is a file, holds no inline list. */
    @Test
    void withoutItTheSnapshotHoldsNoInlineList() {
      byte[] file = tableWithAnInlineList();
      ProtoCodec.Transaction txn = TestProtoActions.txn(update(null));

      Replica<CatalogState> after = TestProtoActions.apply(file, txn);

      assertThat(after.committed().contains(txn.id())).as("landed").isTrue();
      assertThat(after.state().snapshotManifests(tblId)).doesNotContainKey(NEW)
          .containsKey(parent);
    }

    /** Table t, its lists inline, after an append: its catalog object. */
    private byte[] tableWithAnInlineList() {
      LogCatalog lists = catalog(io, LocalCatalogMode.APPEND_ML);
      lists.createNamespace(Namespace.of("ns"));
      Table table = lists.buildTable(id, SCHEMA).create();
      table.newFastAppend().appendFile(dataFile("e0")).commit();
      parent = table.currentSnapshot().snapshotId();
      base = ((org.apache.iceberg.HasTableOperations) table).operations().current();
      CatalogState state = CatalogTestSupport.log(io, CATALOG).read().state();
      tblId = state.tableId(id);
      version = state.tableVersion(tblId);
      assertThat(state.snapshotManifests(tblId).get(parent)).hasSize(1);
      try (InputStream in = io.newInputFile(CATALOG).newStream()) {
        return in.readAllBytes();
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }

    /**
     * An update on the table's version adding {@link #NEW}, main's head on its parent, whose list
     * is a file, as an inline-TM writer sends one; then {@code remove}, if not null.
     */
    private ProtoCodec.UpdateTableInlineAction update(InlineDeltaCodec.RemoveManifestUpdate remove) {
      List<InlineDeltaCodec.DeltaUpdate> updates = new ArrayList<>();
      updates.add(new InlineDeltaCodec.AddSnapshotUpdate(
          NEW, "snap-" + NEW + "-1-list.avro", Map.of("operation", "append"), 0L, null, 1L,
          parent, null, null, Footprint.BLIND));
      updates.add(new InlineDeltaCodec.SetSnapshotRefUpdate("main", NEW, "branch", 0, 0L, 0L));
      if (remove != null) {
        updates.add(remove);
      }
      return ProtoCodec.UpdateTableInlineAction.delta(tblId, version,
          InlineDeltaCodec.encodeDelta(updates, base.lastUpdatedMillis() + 1, base));
    }
  }

  /**
   * Table ns.t, its lists inline, after one append: snapshot {@code parent}, whose list names one
   * manifest. Updates on its version are made by hand, as records no writer sends.
   */
  static final class InlineListTable {
    final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    final int tblId;
    final int version;
    final long parent;
    /** The parent's manifest, its path and its pool entry. */
    final String manifest;
    final ManifestFile entry;
    final org.apache.iceberg.TableMetadata base;
    /** The table's manifest prefix, and its inline metadata as the catalog holds it. */
    final String prefix;
    final byte[] metadata;
    final byte codec;
    final int nsId;
    final int nsVersion;
    /** The catalog object. */
    final byte[] file;

    InlineListTable() {
      TableIdentifier id = TableIdentifier.of("ns", "t");
      LogCatalog writer = catalog(io, LocalCatalogMode.APPEND_ML);
      writer.createNamespace(Namespace.of("ns"));
      Table table = writer.buildTable(id, SCHEMA).create();
      table.newFastAppend().appendFile(dataFile("e0")).commit();
      parent = table.currentSnapshot().snapshotId();
      base = ((org.apache.iceberg.HasTableOperations) table).operations().current();
      CatalogState state = CatalogTestSupport.log(io, CATALOG).read().state();
      tblId = state.tableId(id);
      version = state.tableVersion(tblId);
      List<String> list = state.snapshotManifests(tblId).get(parent);
      assertThat(list).hasSize(1);
      manifest = list.get(0);
      entry = state.manifestPool(tblId).get(manifest);
      prefix = state.manifestListPrefix(tblId);
      metadata = state.inlineMetadata(tblId);
      codec = state.inlineMetadataCodec(tblId);
      nsId = state.namespaceId(Namespace.of("ns"));
      nsVersion = state.namespaceVersion(nsId);
      file = io.bytes(CATALOG);
    }

    /** A create of ns.u from t's metadata, which gives u t's prefix, with {@code lists}. */
    ProtoCodec.CreateTableInlineAction create(byte[] lists) {
      return new ProtoCodec.CreateTableInlineAction(
          -1, nsId, nsVersion, "u", metadata, codec, lists);
    }

    /** The path suffix that names the parent's manifest: its file name. */
    String suffix() {
      return manifest.substring(manifest.lastIndexOf('/') + 1);
    }

    /** New snapshot {@code snapshotId}, a child of the parent, its list inline or a file. */
    InlineDeltaCodec.AddSnapshotUpdate snapshot(long snapshotId, boolean inline) {
      return new InlineDeltaCodec.AddSnapshotUpdate(
          snapshotId, inline ? "" : "snap-" + snapshotId + "-1-list.avro",
          Map.of("operation", "append"), 0L, null, 1L, parent, null, null, Footprint.BLIND);
    }

    /** main moved to {@code snapshotId}. */
    InlineDeltaCodec.SetSnapshotRefUpdate main(long snapshotId) {
      return new InlineDeltaCodec.SetSnapshotRefUpdate("main", snapshotId, "branch", 0, 0L, 0L);
    }

    /** An update of the table on its version, of {@code updates}, encoded as a writer's delta. */
    ProtoCodec.UpdateTableInlineAction update(InlineDeltaCodec.DeltaUpdate... updates) {
      return ProtoCodec.UpdateTableInlineAction.delta(tblId, version,
          InlineDeltaCodec.encodeDelta(List.of(updates), base.lastUpdatedMillis() + 1, base));
    }

    /** The state after a record of {@code update}, which lands. */
    CatalogState landed(ProtoCodec.UpdateTableInlineAction update) {
      ProtoCodec.Transaction txn = TestProtoActions.txn(update);
      Replica<CatalogState> after = TestProtoActions.apply(file, txn);
      assertThat(after.committed().contains(txn.id())).as("landed").isTrue();
      return after.state();
    }
  }

  /**
   * A create's manifest lists (CreateTableInline's delta) that name their manifests under another
   * prefix than the one the table takes failed the read as a broken invariant
   * (Preconditions.checkState in InlineDeltaCodec.applyManifestsOnly), not as a value no writer
   * sends: a create's writer names them under the prefix its metadata gives the table.
   */
  @Nested
  class ACreatesListsUnderAnotherPrefix {
    @Test
    void failTheReadAsAValueNoWriterSends() {
      InlineListTable t = new InlineListTable();
      byte[] lists = InlineDeltaCodec.encodeDelta(List.of(
          new InlineDeltaCodec.AddManifestUpdate(t.parent, t.entry, t.prefix, 0)), 0L);
      // manifest_prefix_digest, field 5, fixed32: the delta's last field
      assertThat(lists[lists.length - 5]).isEqualTo((byte) 0x2d);
      byte[] file = t.file;
      java.util.function.Function<byte[], ProtoCodec.Action> create = t::create;

      ProtoCodec.Transaction txn = TestProtoActions.txn(create.apply(lists));
      assertThat(TestProtoActions.apply(file, txn).committed().contains(txn.id()))
          .as("under the table's prefix, it lands").isTrue();

      byte[] elsewhere = lists.clone();
      elsewhere[elsewhere.length - 4] ^= 1;
      byte[] intention = intentionOf(create.apply(elsewhere));
      unreadable(file, intention);
      org.intentlog.LogView view = AtomicFileLog.decode(file);
      List<byte[]> records = new ArrayList<>(view.records());
      records.add(org.intentlog.wire.LogEnvelope.encodeRecord(UuidV7.newUuidV7(), intention));
      byte[] read = AtomicFileLog.encode(view.checkpoint().orElseThrow(), records);
      assertThatThrownBy(() -> CatalogTestSupport.replay(read))
          .hasRootCauseInstanceOf(ProtoCodec.UndefinedValueException.class)
          .hasStackTraceContaining("under another prefix");
    }
  }

  /**
   * Bug 202 (removal named two ways applied): a RemoveManifest carrying both a path suffix and
   * parent indices was decoded and applied, removing the manifests either names. A writer names a
   * snapshot's removals one way (attachManifestDelta: by index where replay holds the parent's
   * list, else by suffix), so replay now fails the read on one that names them both ways.
   */
  @Nested
  class ARemovalNamingItsManifestsTwoWays {
    private static final long NEW = 35L;

    @Test
    void failsTheRead() {
      InlineListTable t = new InlineListTable();
      unreadable(t.file, intentionOf(t.update(t.snapshot(NEW, true), t.main(NEW),
          new InlineDeltaCodec.RemoveManifestUpdate(NEW, t.suffix(), new int[] {0}))));
    }

    /** Named one way, by its suffix or by its index, the removal applies. */
    @Test
    void namedOneWayItApplies() {
      InlineListTable t = new InlineListTable();
      assertThat(t.landed(t.update(t.snapshot(NEW, true), t.main(NEW),
              new InlineDeltaCodec.RemoveManifestUpdate(NEW, t.suffix())))
          .snapshotManifests(t.tblId).get(NEW)).isEmpty();
      assertThat(t.landed(t.update(t.snapshot(NEW, true), t.main(NEW),
              new InlineDeltaCodec.RemoveManifestUpdate(NEW, new int[] {0})))
          .snapshotManifests(t.tblId).get(NEW)).isEmpty();
    }
  }

  /**
   * Bug 203 (manifest update off a new inline list): a delta's manifest updates build the inline
   * lists of the snapshots it adds, but replay applied one naming a snapshot whose list is a file,
   * one placed before its snapshot's AddSnapshot, and one naming a snapshot the table already held:
   * each gave its snapshot an inline list, its parent's changed, which a snapshot whose list is a
   * file does not have and a snapshot already in the table never changes. A writer sends a delta's
   * manifest updates only for the inline-ML snapshots the delta adds, after each one's AddSnapshot
   * (LogCatalog's sendsList, attachManifestDelta), so replay now fails the read on any other.
   */
  @Nested
  class AManifestUpdateOfNoSnapshotTheDeltaAddsInline {
    private static final long NEW = 36L;

    @Test
    void aRemovalFromASnapshotWhoseListIsAFile() {
      InlineListTable t = new InlineListTable();
      unreadable(t.file, intentionOf(t.update(t.snapshot(NEW, false), t.main(NEW),
          new InlineDeltaCodec.RemoveManifestUpdate(NEW, t.suffix()))));
    }

    @Test
    void anAddToASnapshotWhoseListIsAFile() {
      InlineListTable t = new InlineListTable();
      unreadable(t.file, intentionOf(t.update(t.snapshot(NEW, false), t.main(NEW),
          new InlineDeltaCodec.AddManifestUpdate(NEW, t.entry, "", null))));
    }

    @Test
    void aRemovalBeforeItsSnapshotsAdd() {
      InlineListTable t = new InlineListTable();
      unreadable(t.file, intentionOf(t.update(
          new InlineDeltaCodec.RemoveManifestUpdate(NEW, t.suffix()),
          t.snapshot(NEW, true), t.main(NEW))));
    }

    @Test
    void aRemovalFromASnapshotTheTableHeld() {
      InlineListTable t = new InlineListTable();
      unreadable(t.file, intentionOf(t.update(t.snapshot(NEW, true), t.main(NEW),
          new InlineDeltaCodec.RemoveManifestUpdate(t.parent, t.suffix()))));
    }

    /** A create's lists (full metadata's) for a snapshot its metadata lacks. */
    @Test
    void aCreatesListOfASnapshotItsMetadataLacks() {
      InlineListTable t = new InlineListTable();
      unreadable(t.file, intentionOf(t.create(InlineDeltaCodec.encodeDelta(List.of(
          new InlineDeltaCodec.AddManifestUpdate(t.parent + 1, t.entry, "", 0)), 0L))));
    }

    /** Without them, the snapshot whose list is a file holds no inline list, and its parent's stays. */
    @Test
    void withoutThemTheListsStay() {
      InlineListTable t = new InlineListTable();
      CatalogState state = t.landed(t.update(t.snapshot(NEW, false), t.main(NEW)));
      assertThat(state.snapshotManifests(t.tblId)).doesNotContainKey(NEW);
      assertThat(state.snapshotManifests(t.tblId).get(t.parent)).containsExactly(t.manifest);
    }
  }

  /**
   * Bug 204 (delta on pointer table admitted): a table whose metadata is in a file holds no inline
   * metadata for a delta to change, and an eviction moves its version, so its writer read the
   * version as a pointer table and sends a full update to bring it back inline (LogCatalog). Replay
   * admitted a delta on that version and applied it as nothing, adding the record to the committed
   * set: it now fails the read. On an earlier version, which its writer read inline, a delta is a
   * race the eviction won, rejected.
   */
  @Nested
  class ADeltaOnAPointerTable {
    // db (namespace 1) at version 2, holding table t (1) at version 3, its metadata in a file
    private final byte[] file = TestProtoActions.catalog()
        .ns(1, 0, "db", 2)
        .tbl(1, 1, "t", 3, "s3://bucket/db/t/v3.metadata.json")
        .build();

    private ProtoCodec.UpdateTableInlineAction delta(int version) {
      org.apache.iceberg.TableMetadata base = org.apache.iceberg.TableMetadata.newTableMetadata(
          SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(), "s3://bucket/db/t", Map.of());
      return ProtoCodec.UpdateTableInlineAction.delta(1, version, InlineDeltaCodec.encodeDelta(
          List.of(new InlineDeltaCodec.SetPropertiesUpdate(Map.of("k", "v"), Set.of())),
          base.lastUpdatedMillis() + 1, base));
    }

    @Test
    void onTheVersionItReadFailsTheRead() {
      unreadable(file, intentionOf(delta(3)));
    }

    @Test
    void onAnEarlierVersionIsRejected() {
      ProtoCodec.Transaction txn = TestProtoActions.txn(delta(2));
      Replica<CatalogState> after = TestProtoActions.apply(file, txn);
      assertThat(after.committed().contains(txn.id())).isFalse();
      assertThat(after.state().isInlineTable(1)).isFalse();
    }
  }

  /**
   * Bug 205 (transaction's undone writes dropped): an inline delta carried the statistics and
   * properties whose values differ between the version its writer read and the new metadata. A
   * table transaction that set a snapshot's statistics and then removed them (or set a property
   * and then removed it) carried neither, so its append, which reads neither, merged over another
   * writer's statistics (or property) set since, which stayed. Iceberg's retry applies the
   * transaction's updates again, as a REST server applies the changes its client sends, and ends
   * with none. The delta carries what the commit's own changes write, at their new values.
   */
  @Nested
  class ATransactionsUndoneWrites {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.IntegerType.get()));

    private org.apache.iceberg.DataFile file(String name) {
      return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
          .withPath("mem:///data/" + name + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
    }

    private org.apache.iceberg.StatisticsFile statistics(
        org.apache.iceberg.Snapshot measured, String name) {
      return new org.apache.iceberg.GenericStatisticsFile(
          measured.snapshotId(), "mem:///data/" + name + ".puffin", 100, 10,
          List.of(new org.apache.iceberg.GenericBlobMetadata(
              "apache-datasketches-theta-v1", measured.snapshotId(),
              measured.sequenceNumber(), List.of(1), Map.of("ndv", "3"))));
    }

    private Map<String, String> props(boolean byKey) {
      return Map.of(LogCatalogProperties.CONFLICT_ENCODING, "concern-vector",
          LogCatalogProperties.PROPERTY_MERGE, String.valueOf(byKey));
    }

    /** {@code txn}'s commit, with {@code window} run through another writer just before it. */
    private void racing(InMemoryAtomicFileIO io, org.apache.iceberg.Transaction txn,
        Runnable window) {
      InMemorySharedLog log = LocalCatalogMode.sharedLog(io, "mem:///warehouse/catalog-c");
      boolean[] raced = {false};
      log.intercept(new InMemorySharedLog.Interceptor() {
        @Override
        public InMemorySharedLog.WriteFault beforeWrite(
            InMemorySharedLog.Request request, byte[] payload) {
          if (request == InMemorySharedLog.Request.APPEND && !raced[0]) {
            raced[0] = true;
            window.run();
          }
          return InMemorySharedLog.WriteFault.NONE;
        }
      });
      try {
        txn.commitTransaction();
      } finally {
        log.intercept(null);
      }
      assertThat(raced[0]).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
    void aStatisticsFileSetThenRemovedStaysRemoved(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", props(false));
      catalog.createNamespace(Namespace.of("ns"));
      catalog.buildTable(t, schema).withProperty("format-version", "2").create()
          .newFastAppend().appendFile(file("a")).commit();
      org.apache.iceberg.Snapshot measured = catalog.loadTable(t).currentSnapshot();
      org.apache.iceberg.Transaction txn = catalog.loadTable(t).newTransaction();
      txn.updateStatistics().setStatistics(statistics(measured, "r")).commit();
      txn.updateStatistics().removeStatistics(measured.snapshotId()).commit();
      txn.newFastAppend().appendFile(file("b")).commit();
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", props(false));
      racing(io, txn, () -> other.loadTable(t).updateStatistics()
          .setStatistics(statistics(measured, "w")).commit());
      Table table = catalog.loadTable(t);
      assertThat(table.statisticsFiles()).isEmpty();
      assertThat(table.currentSnapshot().addedDataFiles(table.io()))
          .extracting(f -> f.location()).containsExactly("mem:///data/b.parquet");
    }

    /**
     * A transaction that only set a file and removed it changes nothing a delta could carry: it
     * goes whole, as the new version Iceberg commits for it, and Iceberg's retry removes the file
     * set since.
     */
    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
    void aTransactionThatOnlySetAndRemovedAStatisticsFileGoesWhole(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", props(false));
      catalog.createNamespace(Namespace.of("ns"));
      catalog.buildTable(t, schema).withProperty("format-version", "2").create()
          .newFastAppend().appendFile(file("a")).commit();
      org.apache.iceberg.Snapshot measured = catalog.loadTable(t).currentSnapshot();
      for (boolean race : new boolean[] {false, true}) {
        org.apache.iceberg.Transaction txn = catalog.loadTable(t).newTransaction();
        txn.updateStatistics().setStatistics(statistics(measured, "r")).commit();
        txn.updateStatistics().removeStatistics(measured.snapshotId()).commit();
        if (race) {
          LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", props(false));
          racing(io, txn, () -> other.loadTable(t).updateStatistics()
              .setStatistics(statistics(measured, "w")).commit());
        } else {
          txn.commitTransaction();
        }
        assertThat(catalog.loadTable(t).statisticsFiles()).as("raced: %s", race).isEmpty();
      }
    }

    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
    void aPropertySetThenRemovedStaysRemoved(LocalCatalogMode mode) {
      for (boolean byKey : new boolean[] {false, true}) {
        InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
        LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", props(byKey));
        catalog.createNamespace(Namespace.of("ns"));
        catalog.buildTable(t, schema).withProperty("format-version", "2").withProperty("k", "v0")
            .create().newFastAppend().appendFile(file("a")).commit();
        org.apache.iceberg.Transaction txn = catalog.loadTable(t).newTransaction();
        txn.updateProperties().set("j", "r").commit();
        txn.updateProperties().remove("j").commit();
        txn.updateProperties().set("k", "r").commit();
        txn.updateProperties().set("k", "v0").commit();
        txn.newFastAppend().appendFile(file("b")).commit();
        LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", props(byKey));
        racing(io, txn, () -> other.loadTable(t).updateProperties()
            .set("j", "w").set("k", "w").commit());
        Map<String, String> properties = catalog.loadTable(t).properties();
        assertThat(properties).as("by key: %s", byKey).doesNotContainKey("j");
        assertThat(properties).as("by key: %s", byKey).containsEntry("k", "v0");
      }
    }
  }

  /**
   * Bug 207 (pinned change sent by key): a commit of what Iceberg commits once is pinned to the
   * version its writer read, but its delta shows only what the commit changed in the end. A table
   * transaction that set a property and moved the default partition spec away and back, each a
   * spec the table has, left a delta of properties alone, which a writer that changes properties by
   * key ({@code fileio.catalog.property.merge}) sent by key, pinned. No writer sends that form, so
   * replay refuses it: the record landed, its commit's state was unknown, and every read of the
   * catalog failed on it. A pinned update sends its properties versioned.
   */
  @Nested
  class APinnedChangeOfProperties {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.IntegerType.get()),
        Types.NestedField.optional(2, "data", Types.StringType.get()));
    private final Map<String, String> props = Map.of(
        LogCatalogProperties.CONFLICT_ENCODING, "concern-vector",
        LogCatalogProperties.PROPERTY_MERGE, "true");

    /** A table partitioned by {@code data} and then not: specs 0 and 1, 1 the default. */
    private LogCatalog catalog(LocalCatalogMode mode, InMemoryAtomicFileIO io) {
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", props);
      catalog.createNamespace(Namespace.of("ns"));
      catalog.buildTable(t, schema)
          .withPartitionSpec(
              org.apache.iceberg.PartitionSpec.builderFor(schema).identity("data").build())
          .withProperty("format-version", "2")
          .create()
          .updateSpec().removeField("data").commit();
      return catalog;
    }

    /** {@code table}'s spec moved to 0 and back to 1, around a property set. */
    private void moveTheSpecAndBack(Table table) {
      table.updateSpec().addField("data").commit();
      table.updateProperties().set("k", "v").commit();
      table.updateSpec().removeField("data").commit();
    }

    private void landed(LocalCatalogMode mode, InMemoryAtomicFileIO io) {
      Table table = mode.catalog(io, "mem:///warehouse", "c", props).loadTable(t);
      assertThat(table.properties()).containsEntry("k", "v");
      assertThat(table.spec().specId()).isEqualTo(1);
      assertThat(table.specs()).hasSize(2);
    }

    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
    void aTableTransactionsGoesVersioned(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(mode, io);
      org.apache.iceberg.Transaction txn = catalog.loadTable(t).newTransaction();
      moveTheSpecAndBack(txn.table());
      txn.commitTransaction();
      landed(mode, io);
    }

    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
    void aCatalogTransactionsGoesVersioned(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(mode, io);
      CatalogTransaction txn = catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      moveTheSpecAndBack(txn.asCatalog().loadTable(t));
      txn.commitTransaction();
      landed(mode, io);
    }
  }

  /**
   * Bug 208 (undone sort order dropped): Bug 205's rule, that a delta carries what the commit's own
   * changes write, at their new values, covered properties and statistics alone. A table
   * transaction that set the default sort order and set it back, or the table's location, and
   * changed something else carried neither, so it merged over another writer's sort order (or
   * location) set since, which stayed. Iceberg's retry applies the transaction's updates again and
   * ends with its own, as a REST server applies the changes its client sends. The delta carries the
   * default sort order and the location the commit's own changes set.
   */
  @Nested
  class ATransactionsUndoneOrderAndLocation {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.IntegerType.get()),
        Types.NestedField.optional(2, "data", Types.StringType.get()));
    private final Map<String, String> props =
        Map.of(LogCatalogProperties.CONFLICT_ENCODING, "concern-vector");

    private org.apache.iceberg.DataFile file(String name) {
      return org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
          .withPath("mem:///data/" + name + ".parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
    }

    /** A table sorted by {@code id} (order 1), with a file. */
    private LogCatalog catalog(LocalCatalogMode mode, InMemoryAtomicFileIO io) {
      LogCatalog catalog = mode.catalog(io, "mem:///warehouse", "c", props);
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.buildTable(t, schema).withProperty("format-version", "2").create();
      table.replaceSortOrder().asc("id").commit();
      table.newFastAppend().appendFile(file("a")).commit();
      return catalog;
    }

    /** {@code txn}'s commit, with {@code window} run through another writer just before it. */
    private void racing(InMemoryAtomicFileIO io, org.apache.iceberg.Transaction txn,
        Runnable window) {
      InMemorySharedLog log = LocalCatalogMode.sharedLog(io, "mem:///warehouse/catalog-c");
      boolean[] raced = {false};
      log.intercept(new InMemorySharedLog.Interceptor() {
        @Override
        public InMemorySharedLog.WriteFault beforeWrite(
            InMemorySharedLog.Request request, byte[] payload) {
          if (request == InMemorySharedLog.Request.APPEND && !raced[0]) {
            raced[0] = true;
            window.run();
          }
          return InMemorySharedLog.WriteFault.NONE;
        }
      });
      try {
        txn.commitTransaction();
      } finally {
        log.intercept(null);
      }
      assertThat(raced[0]).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
    void aSortOrderSetBackStaysSetBack(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(mode, io);
      org.apache.iceberg.Transaction txn = catalog.loadTable(t).newTransaction();
      txn.replaceSortOrder().commit(); // unsorted, order 0
      txn.replaceSortOrder().asc("id").commit(); // order 1 again
      txn.newFastAppend().appendFile(file("b")).commit();
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", props);
      racing(io, txn, () -> other.loadTable(t).replaceSortOrder().desc("id").commit());
      Table table = catalog.loadTable(t);
      assertThat(table.sortOrder().orderId()).isEqualTo(1);
      assertThat(table.currentSnapshot().addedDataFiles(table.io()))
          .extracting(f -> f.location()).containsExactly("mem:///data/b.parquet");
    }

    /**
     * A commit that adds snapshots reads the table's location (the table concern) wherever it
     * lands; one of properties does not, unless it carries the location.
     */
    @ParameterizedTest
    @EnumSource(value = LocalCatalogMode.class, names = {"MEMLOG_TM", "MEMLOG_ML"})
    void aLocationSetBackStaysSetBack(LocalCatalogMode mode) {
      InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
      LogCatalog catalog = catalog(mode, io);
      String location = catalog.loadTable(t).location();
      org.apache.iceberg.Transaction txn = catalog.loadTable(t).newTransaction();
      txn.updateLocation().setLocation("mem:///elsewhere/t").commit();
      txn.updateLocation().setLocation(location).commit();
      txn.updateProperties().set("k", "v").commit();
      LogCatalog other = mode.catalog(io, "mem:///warehouse", "c", props);
      racing(io, txn, () -> other.loadTable(t).updateLocation()
          .setLocation("mem:///other/t").commit());
      Table table = catalog.loadTable(t);
      assertThat(table.location()).isEqualTo(location);
      assertThat(table.properties()).containsEntry("k", "v");
    }
  }

  /**
   * Bug 209 (txn FileIO missed newer manifests): a catalog transaction's expiries clean up once it
   * has landed, through the FileIOs of the tables it loaded, against the table read back (C47),
   * whose snapshots name manifests the versions those FileIOs loaded did not: the transaction's
   * own, which the read-back's load had the catalog's producers forget (Bug 162), and those of
   * another writer's commit it landed past. Held in the catalog, with no file, they did not read,
   * and the cleanup kept every file: a staged snapshot's data file leaked. A table's FileIO serves
   * what the catalog's newest read of a later version pools, as the manifest's file would read.
   */
  @Nested
  class ATransactionsFileIOReadsNewerManifests {
    private static final String WAREHOUSE = "mem:///w";
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.LongType.get()));
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    /** A data file of the table, written to the store. */
    private org.apache.iceberg.DataFile stored(int i) throws IOException {
      org.apache.iceberg.DataFile file =
          org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
              .withPath(WAREHOUSE + "/ns/t/data/f" + i + ".parquet")
              .withFileSizeInBytes(10)
              .withRecordCount(1)
              .build();
      try (PositionOutputStream out = io.newOutputFile(file.location()).createOrOverwrite()) {
        out.write(1);
      }
      return file;
    }

    @ParameterizedTest
    @ValueSource(strings = {"its own append", "another writer's append"})
    void aStagedSnapshotsExpiryCleansUpItsFile(String newer) throws IOException {
      LogCatalog catalog = LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c",
          Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "true"));
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.buildTable(t, schema).create();
      org.apache.iceberg.DataFile staged = stored(0);
      table.newFastAppend().appendFile(staged).stageOnly().commit();
      table.newFastAppend().appendFile(stored(1)).commit();
      table.newFastAppend().appendFile(stored(2)).commit();

      org.apache.iceberg.DataFile appended = stored(3);
      CatalogTransaction txn =
          catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      Table inTxn = txn.asCatalog().loadTable(t);
      if (newer.equals("its own append")) {
        inTxn.newFastAppend().appendFile(appended).commit();
      }
      inTxn.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1).commit();
      if (newer.equals("another writer's append")) {
        catalog.loadTable(t).newFastAppend().appendFile(appended).commit();
      }
      txn.commitTransaction();

      Table after = catalog.loadTable(t);
      assertThat(after.currentSnapshot().addedDataFiles(after.io()))
          .extracting(org.apache.iceberg.ContentFile::location)
          .containsExactly(appended.location());
      assertThat(io.newInputFile(staged.location()).exists()).as("the staged snapshot's file")
          .isFalse();
      assertThat(io.newInputFile(appended.location()).exists()).as("the append's file").isTrue();
    }
  }

  /**
   * Bug 210 (evicted table served expired content): a table's FileIO serves what the version its
   * operations loaded holds only while the newest state its catalog has read reaches it (Bug 163),
   * but took a table moved to a metadata file since for one that reached it all. A handle loaded
   * before an expiry served the content of the manifests the expiry removed before the move,
   * where a pointer catalog's handle finds their files deleted, and could plan over the data files
   * the cleanup deleted (soak main15dim-202f-s-3's differential failure). For a moved table the
   * store answers: the move wrote the file of each manifest a retained snapshot named (MD7), and
   * the expiry left none of the ones it removed.
   */
  @Nested
  class AnEvictedTablesStaleHandleReadsNoExpiredManifest {
    private final TableIdentifier t = TableIdentifier.of("ns", "t");
    private final Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.LongType.get()));
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();

    private LogCatalog catalog() {
      return LocalCatalogMode.APPEND_ML.catalog(io, WAREHOUSE, "c",
          Map.of(LogCatalog.INLINE_MANIFEST_CONTENT, "true",
              FileIOCatalog.INLINE_MAX_UPDATE_SIZE, "2048"));
    }

    /** A data file of the table, written to the store. */
    private org.apache.iceberg.DataFile stored(int i) throws IOException {
      org.apache.iceberg.DataFile file =
          org.apache.iceberg.DataFiles.builder(org.apache.iceberg.PartitionSpec.unpartitioned())
              .withPath(WAREHOUSE + "/ns/t/data/f" + i + ".parquet")
              .withFileSizeInBytes(10)
              .withRecordCount(1)
              .build();
      try (PositionOutputStream out = io.newOutputFile(file.location()).createOrOverwrite()) {
        out.write(1);
      }
      return file;
    }

    private Set<String> scanned(Table table) throws IOException {
      Set<String> files = new HashSet<>();
      try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
          table.newScan().planFiles()) {
        tasks.forEach(task -> files.add(task.file().location()));
      }
      return files;
    }

    @ParameterizedTest
    @ValueSource(strings = {"another catalog", "the expiring catalog"})
    void aStaleHandleReadsNoManifestAnExpiryRemovedBeforeTheMove(String which)
        throws IOException {
      LogCatalog writer = catalog();
      writer.createNamespace(Namespace.of("ns"));
      Table table = writer.buildTable(t, schema).create();
      org.apache.iceberg.DataFile first = stored(0);
      table.newFastAppend().appendFile(first).commit();
      LogCatalog reader = which.equals("another catalog") ? catalog() : writer;
      Table stale = reader.loadTable(t);
      assertThat(scanned(stale)).containsExactly(first.location());
      org.apache.iceberg.DataFile second = stored(1);
      table.newOverwrite().deleteFile(first).addFile(second).commit();
      Table live = reader.loadTable(t);
      assertThat(scanned(live)).containsExactly(second.location());
      table.expireSnapshots().expireOlderThan(Long.MAX_VALUE).retainLast(1).commit();

      writer.loadTable(t).updateProperties().set("big", bigValue(6000)).commit();
      assertThat(catalogFile(io).isInlineTable(t)).as("evicted").isFalse();
      reader.loadTable(t); // its catalog reads the expiry and the move

      assertThatThrownBy(() -> scanned(stale))
          .isInstanceOf(org.apache.iceberg.exceptions.NotFoundException.class);
      assertThat(scanned(live)).as("the retained snapshot, from the files the move wrote")
          .containsExactly(second.location());
    }
  }
}
