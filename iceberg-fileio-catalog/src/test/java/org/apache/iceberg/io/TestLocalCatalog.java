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
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.catalog.CatalogTests;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs Iceberg's {@link CatalogTests} against {@link LogCatalog} in every {@link LocalCatalogMode},
 * over {@link InMemoryAtomicFileIO} (with the catalog's log in an {@link
 * org.intentlog.memory.InMemorySharedLog} in the {@code MEMLOG} modes). The cloud drivers ({@code
 * TestS3Catalog*}, {@code GCSCatalogTest*}, {@code ADLSCatalogTest*}) run the same suite against
 * storage, but only under {@code mvn verify} and, for append mode, only on real S3 Express.
 */
public class TestLocalCatalog {

  abstract static class Suite extends CatalogTests<LogCatalog> {
    private InMemoryAtomicFileIO io;

    /** The store this test's catalogs are on. */
    InMemoryAtomicFileIO io() {
      return io;
    }
    private String warehouse;
    private LogCatalog catalog;

    abstract LocalCatalogMode mode();

    /**
     * Properties of the log of the catalog {@code name} in {@code warehouse}, beyond the mode's:
     * none here; a suite on a real account names the log's location there ({@link
     * AzureLogCatalogIT}).
     */
    Map<String, String> logProperties(String warehouse, String name) {
      return Map.of();
    }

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
    protected LogCatalog catalog() {
      return catalog;
    }

    @Override
    protected LogCatalog initCatalog(String name, Map<String, String> additionalProperties) {
      Map<String, String> properties = new java.util.HashMap<>(logProperties(warehouse, name));
      properties.putAll(additionalProperties);
      return mode().catalog(io, warehouse, name, properties);
    }

    @Override
    protected String baseTableLocation(TableIdentifier identifier) {
      return warehouse + "/" + identifier.namespace() + "/" + identifier.name();
    }

    @Override
    protected boolean requiresNamespaceCreate() {
      return true;
    }

    @Override
    protected boolean supportsNestedNamespaces() {
      return true;
    }

    /**
     * CatalogTests registers the metadata location the table had before its drop, which for an
     * inline table is the catalog's own ({@code inline://}) and names no file: an inline table's
     * runs {@link InlineCompatAssertions#runRegisterTableAfterDrop}.
     */
    @Override
    @Test
    public void testRegisterTable() {
      if (!mode().inlineTM) {
        super.testRegisterTable();
        return;
      }
      InlineCompatAssertions.runRegisterTableAfterDrop(
          catalog(), TABLE, SCHEMA, SPEC, WRITE_ORDER, java.util.List.of(FILE_A, FILE_B, FILE_C),
          requiresNamespaceCreate());
    }

    // CatalogTests moves the metadata file on the local file system.
    @Override
    @Test
    public void testLoadTableWithMissingMetadataFile(@TempDir Path tempDir) throws IOException {
      InlineCompatAssertions.runLoadTableWithMissingMetadataFile(
          catalog(), TBL, SCHEMA, requiresNamespaceCreate());
    }

    /**
     * The page sweep, from one listing of the log's page store ({@link
     * InlineCompatAssertions#runPageSweep}): in an inline mode that compacts within the test's
     * commits, so that sealed snapshots have pages.
     */
    @Test
    public void testPageSweep() throws Exception {
      Assumptions.assumeTrue(
          mode().inlineTM && mode().maxAppendCount < 8, "pages within a few commits");
      LogCatalog paged =
          initCatalog(
              "paged",
              Map.of(
                  LogCatalogProperties.SNAPSHOT_BLOCK, "1",
                  LogCatalogProperties.SNAPSHOT_WINDOW, "1"));
      try {
        InlineCompatAssertions.runPageSweep(
            paged, TABLE, SCHEMA, SPEC, java.util.List.of(FILE_A, FILE_B, FILE_C),
            requiresNamespaceCreate());
      } finally {
        paged.close();
      }
    }

    // Inline tables have no metadata.json files to track; use the inline-aware variant.
    @Override
    @Test
    public void testMetadataFileLocationsRemovalAfterCommit() {
      if (mode().inlineTM) {
        InlineCompatAssertions.runMetadataFileLocationsRemovalAfterCommit(
            catalog(), TABLE, NS, SCHEMA, requiresNamespaceCreate());
      } else {
        super.testMetadataFileLocationsRemovalAfterCommit();
      }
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
