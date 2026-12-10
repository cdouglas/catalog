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
package org.apache.iceberg.gcp.gcs;

import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.io.ViewPropertyTransactionCase;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.assertj.core.api.Assertions.setMaxStackTraceElementsDisplayed;

import com.google.cloud.NoCredentials;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.testing.RemoteStorageHelper;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.CatalogTransactionTests;
import org.apache.iceberg.io.CloudMode;
import org.apache.iceberg.io.FileIOCatalog;
import org.apache.iceberg.io.IntegTestEnv;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

public class GCSFileIOCatalogTransactionTests extends CatalogTransactionTests<FileIOCatalog> {
  private static final Logger LOG = LoggerFactory.getLogger(GCSCatalogTest.class);
  private static final String FAKE_GCS_IMAGE = "fsouza/fake-gcs-server:1.56.1";
  private static final int FAKE_GCS_PORT = 4443;
  private static final String TEST_PREFIX = "TEST_BUCKET";

  protected static CloudMode mode;
  private static Storage storage;
  private static GenericContainer<?> fakeGcsContainer;
  private static String testBucket;
  private FileIOCatalog catalog;
  private static String warehouseLocation;
  private static String uniqTestRun;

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
    try (GCSFileIO io = new GCSFileIO(() -> storage)) {
      if (io.listPrefix(warehouseLocation).iterator().hasNext()) {
        io.deletePrefix(warehouseLocation);
      }
    }
  }

  @BeforeAll
  public static void initStorage() throws IOException {
    uniqTestRun = randomAlphabetic(8);
    LOG.info("TEST RUN: " + uniqTestRun);
    String credsPath = System.getenv(IntegTestEnv.GOOGLE_APPLICATION_CREDENTIALS);
    File credFile = credsPath != null ? new File(credsPath) : null;
    if (credFile != null && credFile.exists()) {
      mode = CloudMode.REAL_GCS;
      testBucket = IntegTestEnv.require(IntegTestEnv.GCS_TEST_BUCKET);
      try (FileInputStream creds = new FileInputStream(credFile)) {
        storage = RemoteStorageHelper.create(testBucket, creds).getOptions().getService();
        LOG.info("Using remote GCS (creds from {}), bucket={}", credsPath, testBucket);
      }
    } else if (IntegTestEnv.requireRealCloud()) {
      throw new IllegalStateException(
          "-Preal-cloud requires "
              + IntegTestEnv.GOOGLE_APPLICATION_CREDENTIALS
              + " and "
              + IntegTestEnv.GCS_TEST_BUCKET
              + ". See docs/INTEGRATION_TESTING.md.");
    } else {
      mode = CloudMode.FAKE_GCS;
      testBucket = "casalog-" + UUID.randomUUID().toString().substring(0, 8);
      fakeGcsContainer =
          new GenericContainer<>(DockerImageName.parse(FAKE_GCS_IMAGE))
              .withExposedPorts(FAKE_GCS_PORT)
              .withCommand(
                  "-scheme", "http",
                  "-port", String.valueOf(FAKE_GCS_PORT));
      fakeGcsContainer.start();
      String endpoint =
          "http://"
              + fakeGcsContainer.getHost()
              + ":"
              + fakeGcsContainer.getMappedPort(FAKE_GCS_PORT);
      updateFakeGcsExternalUrl(endpoint);
      storage =
          StorageOptions.newBuilder()
              .setHost(endpoint)
              .setProjectId("test-project")
              .setCredentials(NoCredentials.getInstance())
              .build()
              .getService();
      try {
        storage.create(BucketInfo.of(testBucket));
      } catch (StorageException e) {
        if (e.getCode() != 409) { // already exists
          throw e;
        }
      }
      LOG.info("Using fake-gcs-server Testcontainers emulator at {}, bucket={}", endpoint, testBucket);
    }
    // show ridiculous stack traces
    setMaxStackTraceElementsDisplayed(Integer.MAX_VALUE);
  }

  @AfterAll
  public static void tearDownStorage() {
    if (fakeGcsContainer != null) {
      fakeGcsContainer.stop();
      fakeGcsContainer = null;
    }
  }

  private static void updateFakeGcsExternalUrl(String externalUrl) throws IOException {
    URL url = new URL(externalUrl + "/_internal/config");
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod("PUT");
    conn.setRequestProperty("Content-Type", "application/json");
    conn.setDoOutput(true);
    byte[] body = ("{\"externalUrl\":\"" + externalUrl + "\"}").getBytes();
    try (OutputStream out = conn.getOutputStream()) {
      out.write(body);
    }
    int code = conn.getResponseCode();
    if (code / 100 != 2) {
      throw new IOException("fake-gcs-server /_internal/config returned HTTP " + code);
    }
  }

  @BeforeEach
  public void before(TestInfo info) {
    // XXX don't call io.initialize(), as it will overwrite this config
    GCSFileIO io = new GCSFileIO(() -> storage);

    final String testName = info.getTestMethod().orElseThrow(RuntimeException::new).getName();
    warehouseLocation =
        "gs://" + testBucket + "/" + TEST_PREFIX + "/" + uniqTestRun + "/" + testName;
    cleanupWarehouseLocation();
    final Map<String, String> properties = Maps.newHashMap();
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouseLocation);
    // GCSFileIO.supportsAppend() returns false, so the catalog coerces every
    // commit to CAS regardless of fileio.catalog.max.append.count.
    properties.put("fileio.catalog.inline", String.valueOf(inlineTM()));
    properties.put("fileio.catalog.inline.manifests", String.valueOf(inlineML()));
    final String location = warehouseLocation + "/catalog";
    catalog =
        new FileIOCatalog("test", location, io, Maps.newHashMap());
    catalog.initialize(testName, properties);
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

  static final Random RANDOM = new Random();

  static String randomAlphabetic(int count) {
    assert count >= 0;
    StringBuilder ret = new StringBuilder();
    for (int i = 0; i < count; ++i) {
      ret.append((char) ('a' + RANDOM.nextInt(26)));
    }
    return ret.toString();
  }
}
