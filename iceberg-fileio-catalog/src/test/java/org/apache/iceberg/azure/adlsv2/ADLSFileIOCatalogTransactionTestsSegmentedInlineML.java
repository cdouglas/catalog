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

import java.util.Map;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * {@link ADLSFileIOCatalogTransactionTests} on the segmented log, its catalog object in the account
 * through {@link ADLSFileIO} ({@link SegmentedLogSuites}), with inline table metadata and manifest
 * lists.
 */
@ExtendWith(ADLSCatalogTest.SuccessCleanupExtension.class)
public class ADLSFileIOCatalogTransactionTestsSegmentedInlineML
    extends ADLSFileIOCatalogTransactionTests {
  @Override
  protected Map<String, String> logProperties() {
    return SegmentedLogSuites.properties();
  }

  @Override
  protected boolean loadsByName() {
    return true;
  }

  @Override
  protected boolean inlineTM() {
    return true;
  }

  @Override
  protected boolean inlineML() {
    return true;
  }

  /** The catalog object is a Block Blob, and the log's segments beside it Append Blobs. */
  @Test
  public void theCatalogObjectIsABlockBlobAndItsSegmentsAppendBlobs() {
    Assumptions.assumeTrue(account() != null, "a real account");
    for (int i = 0; i < 2 * SegmentedLogSuites.SEGMENT_RECORDS; i++) {
      catalog().createNamespace(Namespace.of("ns" + i), Maps.newHashMap());
    }
    String sas =
        azureProperties()
            .get(AzureProperties.ADLS_SAS_TOKEN_PREFIX + account() + ".dfs.core.windows.net");
    SegmentedLogSuites.assertBlobTypes(account(), sas, warehouseLocation());
  }
}
