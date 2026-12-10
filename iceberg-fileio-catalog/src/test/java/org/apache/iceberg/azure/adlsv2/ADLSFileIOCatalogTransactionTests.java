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
package org.apache.iceberg.azure.adlsv2;

import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.io.ViewPropertyTransactionCase;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.assertj.core.api.Assertions.setMaxStackTraceElementsDisplayed;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import com.azure.storage.file.datalake.DataLakeFileSystemClientBuilder;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.catalog.CatalogTransactionTests;
import org.apache.iceberg.io.CloudMode;
import org.apache.iceberg.io.FileIOCatalog;
import org.apache.iceberg.io.IntegTestEnv;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ExtendWith(ADLSCatalogTest.SuccessCleanupExtension.class)
public class ADLSFileIOCatalogTransactionTests extends CatalogTransactionTests<FileIOCatalog> {
  private static final String TEST_PREFIX = "TEST_BUCKET";
  private static final Logger LOG = LoggerFactory.getLogger(ADLSCatalogTest.class);
  protected static AzuriteContainer azuriteContainer = null;

  protected static CloudMode mode;
  private static Map<String, String> azureProperties;
  private static String account;
  private static String container;
  private FileIOCatalog catalog;
  private static String warehouseLocation;
  private static String uniqTestRun;

  /**
   * The catalog's max.append.count for this suite. Subclasses override to flip the
   * commit policy: 10000 (default) exercises the append branch via {@code ADLSFileIO}'s
   * lease-protected appends; 0 forces CAS on every commit.
   */
  protected int maxAppendCount() {
    return 10_000;
  }

  /** Whether the catalog inlines TableMetadata. Default off; subclasses opt in. */
  protected boolean inlineTM() {
    return false;
  }

  /**
   * Whether the catalog inlines manifest lists. Requires {@link #inlineTM()} to be true; the
   * format rejects {@code inline.manifests=true} without {@code inline=true}.
   */
  protected boolean inlineML() {
    return false;
  }

  /**
   * The catalog's log beyond its object's: none here (the one-object log); the segmented log's
   * suites give {@link SegmentedLogSuites#properties()}.
   */
  protected Map<String, String> logProperties() {
    return Map.of();
  }

  /**
   * Whether the catalog loads its FileIO by name ({@code io-impl}, the account's signature among
   * its properties), as a deployment does, rather than being given one.
   */
  protected boolean loadsByName() {
    return false;
  }

  /** The account, container and signature of a real-account run; null on the emulator. */
  protected static String account() {
    return azureProperties == null ? null : account;
  }

  protected static String container() {
    return container;
  }

  protected static Map<String, String> azureProperties() {
    return azureProperties;
  }

  protected static String warehouseLocation() {
    return warehouseLocation;
  }

  @BeforeAll
  public static void initStorage() throws IOException {
    uniqTestRun = UUID.randomUUID().toString();
    LOG.info("TEST RUN: {}", uniqTestRun);
    if (IntegTestEnv.isSet(IntegTestEnv.AZURE_STORAGE_ACCOUNT)) {
      mode = CloudMode.REAL_ADLS;
      account = IntegTestEnv.require(IntegTestEnv.AZURE_STORAGE_ACCOUNT);
      container = IntegTestEnv.require(IntegTestEnv.AZURE_TEST_CONTAINER);
      String sasToken = IntegTestEnv.require(IntegTestEnv.AZURE_STORAGE_SAS_TOKEN);
      azureProperties = Maps.newHashMap();
      azureProperties.put(
          AzureProperties.ADLS_SAS_TOKEN_PREFIX + account + ".dfs.core.windows.net", sasToken);
      LOG.info("Using real ADLS via SAS, account={} container={}", account, container);
    } else if (IntegTestEnv.requireRealCloud()) {
      throw new IllegalStateException(
          "-Preal-cloud requires "
              + IntegTestEnv.AZURE_STORAGE_ACCOUNT
              + ", "
              + IntegTestEnv.AZURE_STORAGE_SAS_TOKEN
              + ", and "
              + IntegTestEnv.AZURE_TEST_CONTAINER
              + ". See docs/INTEGRATION_TESTING.md.");
    } else {
      mode = CloudMode.AZURITE;
      azuriteContainer = new AzuriteContainer(AzuriteEmulatorCanaries.AZURITE_IMAGE);
      azuriteContainer.start();
      account = AzuriteContainer.ACCOUNT;
      container = AzuriteContainer.STORAGE_CONTAINER;
      LOG.info("Using Azurite Testcontainers emulator");
    }
    // show ridiculous stack traces
    setMaxStackTraceElementsDisplayed(Integer.MAX_VALUE);
  }

  @BeforeEach
  public void before(TestInfo info) {
    if (mode == CloudMode.AZURITE) {
      mode.assumeRealCloud(
          "DataLake rename (ADLSFileIO's CAS renames a staged Append Blob onto the catalog "
              + "file; Azurite has no Data Lake endpoint and returns HTTP 400)");
    }
    final ADLSFileIO io;
    if (null == azureProperties) {
      azuriteContainer.createStorageContainer();
      final AzureProperties azureProps = spy(new AzureProperties());
      doAnswer(
              invoke -> {
                DataLakeFileSystemClientBuilder clientBuilder = invoke.getArgument(1);
                clientBuilder.endpoint(azuriteContainer.endpoint());
                clientBuilder.credential(azuriteContainer.credential());
                return null;
              })
          .when(azureProps)
          .applyClientConfiguration(any(), any());
      io = new ADLSFileIO(azureProps);
    } else {
      io = new ADLSFileIO(azureProperties);
    }

    final String testName = info.getTestMethod().orElseThrow(RuntimeException::new).getName();
    warehouseLocation =
        warehouseUrl(
            TEST_PREFIX + "/" + uniqTestRun + "/" + testName + "_" + info.getDisplayName());
    cleanupWarehouseLocation();

    final Map<String, String> properties = Maps.newHashMap();
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouseLocation);
    properties.put("fileio.catalog.max.append.count", String.valueOf(maxAppendCount()));
    properties.put("fileio.catalog.inline", String.valueOf(inlineTM()));
    properties.put("fileio.catalog.inline.manifests", String.valueOf(inlineML()));
    properties.putAll(logProperties());
    if (loadsByName()) {
      io.close();
      catalog = byName(testName, properties);
      return;
    }
    final String location = warehouseLocation + "/catalog";
    catalog = new FileIOCatalog("test", location, io, Maps.newHashMap());
    catalog.initialize(testName, properties);
  }

  @AfterAll
  public static void afterAll() {
    if (azuriteContainer != null) {
      azuriteContainer.stop();
    }
  }

  @AfterEach
  public void baseAfter() {
    if (azuriteContainer != null) {
      try {
        azuriteContainer.deleteStorageContainer();
      } catch (RuntimeException ignored) {
        // best-effort: the container may not have been created (test skipped in @BeforeEach)
      }
    }
  }

  // Don't keep artifacts from successful tests
  static class SuccessCleanupExtension implements TestWatcher {
    @Override
    public void testSuccessful(ExtensionContext ctxt) {
      cleanupWarehouseLocation();
    }
  }

  static void cleanupWarehouseLocation() {
    // TODO: remove test data if test passed
  }

  /**
   * A catalog loaded as an engine loads one: by its no-arg constructor, its FileIO by name, with
   * the account's signature among its properties, at {@code <warehouse>/catalog}.
   */
  static FileIOCatalog byName(String name, Map<String, String> catalogProperties) {
    Map<String, String> properties = Maps.newHashMap(catalogProperties);
    properties.putAll(azureProperties);
    properties.put(CatalogProperties.FILE_IO_IMPL, ADLSFileIO.class.getName());
    FileIOCatalog byName = new FileIOCatalog();
    byName.initialize(name, properties);
    return byName;
  }

  private static String warehouseUrl(String path) {
    return String.format("abfs://%s@%s.dfs.core.windows.net/%s", container, account, path);
  }

  /** Where the catalog inlines and merges properties by key: {@link ViewPropertyTransactionCase}. */
  @Override
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aViewChangeFailsWhereTheViewChangedSince(
      CatalogTransaction.IsolationLevel isolation) {
    if (inlineTM() && catalog().propertyMerge()) {
      ViewPropertyTransactionCase.landsPastAnotherWritersChange(catalog(), isolation);
    } else {
      super.aViewChangeFailsWhereTheViewChangedSince(isolation);
    }
  }

  @Override
  protected boolean conflictsOnTableVersions() {
    // an inline table's snapshot changes are judged where they land; a pointer table's update
    // applies only on the version the transaction first read (errata D12)
    return !inlineTM();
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

  @Override
  protected FileIOCatalog catalog() {
    return catalog;
  }
}
