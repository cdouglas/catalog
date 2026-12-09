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

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.CatalogTransactionTests;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Runs Iceberg's {@link CatalogTransactionTests} against {@link LogCatalog} in every {@link
 * LocalCatalogMode}, over {@link InMemoryAtomicFileIO} (with the catalog's log in an {@link
 * org.intentlog.memory.InMemorySharedLog} in the {@code MEMLOG} modes). Companion to {@link
 * TestLocalCatalog}.
 */
public class TestLocalCatalogTransaction {

  abstract static class Suite extends CatalogTransactionTests<LogCatalog> {
    private InMemoryAtomicFileIO io;

    /** The store this test's catalogs are on. */
    InMemoryAtomicFileIO io() {
      return io;
    }
    private LogCatalog catalog;

    abstract LocalCatalogMode mode();

    /** As {@link TestLocalCatalog.Suite#logProperties}. */
    Map<String, String> logProperties(String warehouse, String name) {
      return Map.of();
    }

    private String warehouse;

    @BeforeEach
    public void before() {
      io = new InMemoryAtomicFileIO();
      warehouse = "mem:///warehouse-" + UUID.randomUUID();
      catalog = mode().catalog(io, warehouse, "test", logProperties(warehouse, "test"));
    }

    @AfterEach
    public void checkCommitPolicy() {
      mode().assertCommitPolicy(io);
      CheckpointRoundTrip.assertEveryWrite(io);
    }

    @Override
    protected boolean conflictsOnTableVersions() {
      // an inline table's snapshot changes are judged where they land; a pointer table's update
      // applies only on the version the transaction first read (errata D12)
      return !mode().inlineTM;
    }

    @Override
    protected boolean conflictsOnTableVersionsForCommitOnceUpdates() {
      // a ref, schema or partition-spec change applies only on the version first read (errata D12)
      return true;
    }

    @Override
    protected boolean judgesScanReadsByRef() {
      // a scan read is a read witness, which the encoding judges by what changed of its ref
      return true;
    }

    /**
     * A transaction's change of an inline view's properties alone goes as one, read at the
     * version the transaction read (docs/SPEC.md "Property Changes"): where the catalog inlines,
     * it lands past another writer's property change since, both keys standing, as Iceberg's
     * retry of the update and a REST server would commit it, with the transaction's other
     * changes. A pointer catalog sends the view's whole metadata, which applies only on that
     * version: the fork's case.
     */
    @Override
    @ParameterizedTest
    @EnumSource(CatalogTransaction.IsolationLevel.class)
    public void aViewChangeFailsWhereTheViewChangedSince(
        CatalogTransaction.IsolationLevel isolation) {
      if (!mode().inlineTM) {
        super.aViewChangeFailsWhereTheViewChangedSince(isolation);
        return;
      }
      TableIdentifier table = TableIdentifier.of("ns", "a");
      TableIdentifier view = TableIdentifier.of("ns", "v");
      catalog.createNamespace(Namespace.of("ns"));
      catalog.buildTable(table, SCHEMA).withPartitionSpec(SPEC).create();
      catalog.buildView(view).withSchema(SCHEMA).withDefaultNamespace(Namespace.of("ns"))
          .withQuery("spark", "SELECT * FROM a").create();
      CatalogTransaction txn = catalog.createTransaction(isolation);
      txn.asViewCatalog().loadView(view).updateProperties().set("k", "tx").commit();
      txn.asCatalog().loadTable(table).newFastAppend().appendFile(FILE_A).commit();

      catalog.loadView(view).updateProperties().set("other", "1").commit();

      txn.commitTransaction();
      assertThat(catalog.loadView(view).properties())
          .containsEntry("k", "tx")
          .containsEntry("other", "1");
      assertThat(files(table)).containsExactly(FILE_A.location());
    }

    /**
     * A transaction's snapshot changes to an inline table are judged where its record lands
     * (errata D12): a snapshot isolation transaction's appends to two inline-ML tables, one of
     * which another writer appended to first, commit together, as a retry of them would. Iceberg's
     * REST server fails the transaction on the raced table's requirements. Here it fails where the
     * append cannot move onto the branch's new head: an inline-TM table's manifest list is a file
     * built on the old one (the encoding's {@code ref: advanced}), and a pointer table's update
     * applies only on the version the transaction first read. Then neither table changes. A
     * serializable transaction commits as a snapshot one: it loaded the tables but scanned
     * nothing, and a load is not a read.
     */
    @ParameterizedTest
    @EnumSource(CatalogTransaction.IsolationLevel.class)
    public void aRacedAppendCommitsWhereARetryWould(CatalogTransaction.IsolationLevel isolation) {
      TableIdentifier raced = TableIdentifier.of("ns", "raced");
      TableIdentifier other = TableIdentifier.of("ns", "other");
      catalog.createNamespace(Namespace.of("ns"));
      catalog.buildTable(raced, SCHEMA).withPartitionSpec(SPEC).create()
          .newFastAppend().appendFile(FILE_A).commit();
      catalog.buildTable(other, SCHEMA).withPartitionSpec(SPEC).create();

      CatalogTransaction txn = catalog.createTransaction(isolation);
      txn.asCatalog().loadTable(raced).newFastAppend().appendFile(FILE_B).commit();
      txn.asCatalog().loadTable(other).newFastAppend().appendFile(FILE_D).commit();
      // another writer appends to the first table, moving its main branch
      catalog.loadTable(raced).newFastAppend().appendFile(FILE_C).commit();

      if (mode().inlineML) {
        txn.commitTransaction();
        assertThat(files(raced))
            .containsExactlyInAnyOrder(FILE_A.location(), FILE_B.location(), FILE_C.location());
        assertThat(files(other)).containsExactly(FILE_D.location());
      } else {
        assertThatThrownBy(txn::commitTransaction)
            .isInstanceOfAny(CommitFailedException.class, ValidationException.class);
        assertThat(files(raced))
            .containsExactlyInAnyOrder(FILE_A.location(), FILE_C.location());
        assertThat(files(other)).isEmpty();
      }
    }

    /**
     * A table a transaction creates, which its names found absent, stages its snapshots as the
     * catalog stores them, whether or not its operations read the catalog first ({@code
     * createsAbsentTablesUnread}): in an inline-ML catalog its manifest lists go inline, through
     * operations that are a {@code ManifestListSink}, and no list is written to a file; in any
     * other, each list is a file. Created through {@code create()} and through {@code
     * createTransaction()}, an append to each.
     */
    @ParameterizedTest
    @EnumSource(CatalogTransaction.IsolationLevel.class)
    public void aTableCreatedInATransactionStagesItsSnapshotsAsTheCatalogStoresThem(
        CatalogTransaction.IsolationLevel isolation) {
      TableIdentifier created = TableIdentifier.of("ns", "created");
      TableIdentifier staged = TableIdentifier.of("ns", "staged");
      catalog.createNamespace(Namespace.of("ns"));

      CatalogTransaction txn = catalog.createTransaction(isolation);
      txn.asCatalog().buildTable(created, SCHEMA).withPartitionSpec(SPEC).create()
          .newFastAppend().appendFile(FILE_A).commit();
      org.apache.iceberg.Transaction create =
          txn.asCatalog().buildTable(staged, SCHEMA).withPartitionSpec(SPEC).createTransaction();
      create.newFastAppend().appendFile(FILE_B).commit();
      create.commitTransaction();
      txn.commitTransaction();

      assertThat(files(created)).containsExactly(FILE_A.location());
      assertThat(files(staged)).containsExactly(FILE_B.location());
      LogCatalog reader = mode().catalog(io, warehouse, "test", logProperties(warehouse, "test"));
      for (TableIdentifier table : java.util.List.of(created, staged)) {
        org.apache.iceberg.Snapshot snapshot = reader.loadTable(table).currentSnapshot();
        if (mode().inlineML) {
          assertThat(snapshot).as("%s's list is inline", table)
              .isInstanceOf(org.apache.iceberg.InlineSnapshot.class);
        } else {
          assertThat(snapshot.manifestListLocation()).as("%s's list is a file", table)
              .isNotNull();
        }
      }
      int lists = 0;
      for (FileInfo file : io.listPrefix(warehouse)) {
        if (file.location().contains("/metadata/snap-")) {
          lists += 1;
        }
      }
      assertThat(lists).as("manifest list files").isEqualTo(mode().inlineML ? 0 : 2);
    }

    private Set<String> files(TableIdentifier table) {
      Set<String> files = new TreeSet<>();
      try (CloseableIterable<FileScanTask> tasks =
          catalog.loadTable(table).newScan().planFiles()) {
        tasks.forEach(task -> files.add(task.file().location()));
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      return files;
    }

    @Override
    protected LogCatalog catalog() {
      return catalog;
    }
  }

  @Nested
  class Append extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.APPEND;
    }
  }

  @Nested
  class AppendInlineTM extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.APPEND_TM;
    }
  }

  @Nested
  class AppendInlineML extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.APPEND_ML;
    }
  }

  @Nested
  class Cas extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.CAS;
    }
  }

  @Nested
  class CasInlineTM extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.CAS_TM;
    }
  }

  @Nested
  class CasInlineML extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.CAS_ML;
    }
  }

  @Nested
  class Compact extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.COMPACT;
    }
  }

  @Nested
  class CompactInlineTM extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.COMPACT_TM;
    }
  }

  @Nested
  class CompactInlineML extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.COMPACT_ML;
    }
  }

  @Nested
  class SharedLog extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.MEMLOG;
    }
  }

  @Nested
  class SharedLogInlineTM extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.MEMLOG_TM;
    }
  }

  @Nested
  class SharedLogInlineML extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.MEMLOG_ML;
    }
  }

  @Nested
  class AzureLog extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.AZLOG;
    }
  }

  @Nested
  class AzureLogInlineTM extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.AZLOG_TM;
    }
  }

  @Nested
  class AzureLogInlineML extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.AZLOG_ML;
    }
  }

  @Nested
  class KafkaLog extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.KAFLOG;
    }
  }

  @Nested
  class KafkaLogInlineTM extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.KAFLOG_TM;
    }
  }

  @Nested
  class KafkaLogInlineML extends Suite {
    @Override
    LocalCatalogMode mode() {
      return LocalCatalogMode.KAFLOG_ML;
    }
  }
}
