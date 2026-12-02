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
package org.apache.iceberg.aws.s3;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.catalog.CatalogTests;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloudMode;
import org.apache.iceberg.io.FileIOCatalog;
import org.apache.iceberg.io.InlineCompatAssertions;
import org.apache.iceberg.io.IntegTestEnv;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.SerializableSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.services.s3.S3Client;

@ExtendWith(TestS3Catalog.SuccessCleanupExtension.class)
public class TestS3Catalog extends CatalogTests<FileIOCatalog> {

  protected static CloudMode mode;
  private static VersityGwContainer s3Emulator;
  // Admin client for bucket setup. Each FileIO gets its own client from newClient:
  // S3FileIO closes the client it is given, so sharing one closed it for the rest of
  // the class ("Connection pool shut down").
  private static S3Client s3Client;
  private static SerializableSupplier<S3Client> newClient;
  private static String testBucket;
  private static String uniqTestRun;
  private static String warehouseLocation;

  private FileIOCatalog catalog;

  /**
   * The catalog's max.append.count for this suite. Subclasses override to flip the
   * commit policy: 10000 (default) exercises the append branch on S3 Express One Zone;
   * 0 forces CAS on every commit.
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

  // Don't keep artifacts from successful tests
  static class SuccessCleanupExtension implements TestWatcher {
    @Override
    public void testSuccessful(ExtensionContext ctxt) {
      cleanupWarehouseLocation();
    }
  }

  static void cleanupWarehouseLocation() {
    // TODO use FileIO
  }

  @BeforeAll
  public static void initStorage() {
    uniqTestRun = UUID.randomUUID().toString();
    System.err.println("TEST RUN: " + uniqTestRun); // (logging disabled in tests)
    if (IntegTestEnv.isSet(IntegTestEnv.AWS_ACCESS_KEY_ID)) {
      mode = CloudMode.REAL_S3;
      newClient = () -> AwsClientFactories.defaultFactory().s3();
      s3Client = newClient.get();
      testBucket = IntegTestEnv.require(IntegTestEnv.AWS_TEST_BUCKET);
      System.err.println("Using real S3, bucket=" + testBucket);
    } else if (IntegTestEnv.requireRealCloud()) {
      throw new IllegalStateException(
          "-Preal-cloud requires "
              + IntegTestEnv.AWS_ACCESS_KEY_ID
              + " and "
              + IntegTestEnv.AWS_TEST_BUCKET
              + ". See docs/INTEGRATION_TESTING.md.");
    } else {
      mode = CloudMode.VERSITYGW;
      s3Emulator = new VersityGwContainer();
      s3Emulator.start();
      final URI endpoint = s3Emulator.endpoint();
      newClient = () -> VersityGwContainer.createS3Client(endpoint);
      s3Client = newClient.get();
      testBucket = "casalog-" + UUID.randomUUID().toString().substring(0, 8);
      s3Client.createBucket(b -> b.bucket(testBucket));
      System.err.println("Using versitygw Testcontainers emulator, bucket=" + testBucket);
    }
  }

  @AfterAll
  public static void tearDownStorage() {
    if (s3Client != null) {
      s3Client.close();
      s3Client = null;
    }
    if (s3Emulator != null) {
      s3Emulator.stop();
      s3Emulator = null;
    }
  }

  @BeforeEach
  public void before(TestInfo info) {
    if (mode == CloudMode.VERSITYGW && maxAppendCount() > 0) {
      mode.assumeRealCloud("S3 Express writeOffsetBytes (APPEND-mode commits)");
    }
    final String testName = info.getTestMethod().orElseThrow(RuntimeException::new).getName();
    warehouseLocation =
        "s3://" + testBucket + "/" + uniqTestRun + "/" + testName + "_" + info.getDisplayName();
    cleanupWarehouseLocation();

    final S3FileIO io = new S3FileIO(newClient);
    io.initialize(Maps.newHashMap());
    final String location = warehouseLocation + "/catalog";

    final Map<String, String> properties = Maps.newHashMap();
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouseLocation);
    properties.put("fileio.catalog.max.append.count", String.valueOf(maxAppendCount()));
    properties.put("fileio.catalog.inline", String.valueOf(inlineTM()));
    properties.put("fileio.catalog.inline.manifests", String.valueOf(inlineML()));
    // CatalogTests.testDefault*Properties / testOverride*Properties expect
    // catalog() to come configured with table-default.* / table-override.*
    properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key1", "catalog-default-key1");
    properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key2", "catalog-default-key2");
    properties.put(CatalogProperties.TABLE_DEFAULT_PREFIX + "override-key3", "catalog-default-key3");
    properties.put(CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key3", "catalog-override-key3");
    properties.put(CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key4", "catalog-override-key4");
    catalog = new FileIOCatalog("test", location, io, Maps.newHashMap());
    catalog.initialize(testName, properties);
  }

  @AfterEach
  public void after() {
    // TODO
  }

  @Override
  protected String baseTableLocation(TableIdentifier identifier) {
    return warehouseLocation + "/" + identifier.namespace() + "/" + identifier.name();
  }

  // CatalogTests moves the metadata file on the local file system.
  @Override
  @Test
  public void testLoadTableWithMissingMetadataFile(@TempDir Path tempDir) throws IOException {
    InlineCompatAssertions.runLoadTableWithMissingMetadataFile(
        catalog(), TBL, SCHEMA, requiresNamespaceCreate());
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
   * The page sweep on this store, from one listing of the catalog's page store ({@link
   * InlineCompatAssertions#runPageSweep}): in an inline mode that compacts within the test's
   * commits, so that sealed snapshots have pages.
   */
  @Test
  public void testPageSweep() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        inlineTM() && maxAppendCount() < 8, "pages within a few commits");
    FileIOCatalog paged =
        initCatalog(
            "paged",
            Map.of("fileio.catalog.snapshot.block", "1", "fileio.catalog.snapshot.window", "1"));
    try {
      InlineCompatAssertions.runPageSweep(
          paged, TABLE, SCHEMA, SPEC, java.util.List.of(FILE_A, FILE_B, FILE_C),
          requiresNamespaceCreate());
    } finally {
      paged.close();
    }
  }

  @Override
  protected FileIOCatalog catalog() {
    return catalog;
  }

  @Override
  protected FileIOCatalog initCatalog(String catalogName, Map<String, String> additionalProperties) {
    final S3FileIO io = new S3FileIO(newClient);
    io.initialize(Maps.newHashMap());
    final String location = warehouseLocation + "/catalog-" + catalogName;
    final Map<String, String> properties = Maps.newHashMap();
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouseLocation);
    properties.put("fileio.catalog.max.append.count", String.valueOf(maxAppendCount()));
    properties.put("fileio.catalog.inline", String.valueOf(inlineTM()));
    properties.put("fileio.catalog.inline.manifests", String.valueOf(inlineML()));
    properties.putAll(additionalProperties);
    FileIOCatalog c = new FileIOCatalog(catalogName, location, io, Maps.newHashMap());
    c.initialize(catalogName, properties);
    return c;
  }
}
