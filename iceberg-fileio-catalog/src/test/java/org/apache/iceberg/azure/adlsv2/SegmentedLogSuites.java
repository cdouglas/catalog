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

import static org.assertj.core.api.Assertions.assertThat;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobType;
import com.azure.storage.blob.models.ListBlobsOptions;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.io.LogCatalogProperties;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

/**
 * The segmented log (docs/LOG_SEGMENTS.md) for the ADLS catalog suites: catalogs loaded by name on
 * {@code fileio.catalog.log} {@code azure-append}, their catalog object in the account through
 * {@link ADLSFileIO} (a Block Blob that each change replaces by one conditional Put Blob, as the
 * catalog gives its FileIO {@code adls.atomic.blob-type} {@code block-blob}: errata D58 (Block Blob
 * catalog object)), their segments Append Blobs beside it, at the default prefix {@code <catalog
 * object>.segments}, signed by the account's signature among the catalog's properties. Segments of
 * {@link #SEGMENT_RECORDS} records move the log on every few commits, and a retirement TTL of 0
 * lets a checkpoint delete what it retires at once.
 */
final class SegmentedLogSuites {
  static final int SEGMENT_RECORDS = 4;

  private SegmentedLogSuites() {}

  static Map<String, String> properties() {
    return Map.of(
        LogCatalogProperties.LOG, LogCatalogProperties.LOG_AZURE_APPEND,
        LogCatalogProperties.LOG_SEGMENT_RECORDS, String.valueOf(SEGMENT_RECORDS),
        LogCatalogProperties.LOG_RETIRE_TTL_MS, "0");
  }

  /**
   * The blob types under the warehouse {@code warehouse} (an {@code abfs://} location) of the
   * account: its catalog object's, and its segments', by name.
   */
  static Map<String, BlobType> blobTypes(String account, String sas, String warehouse) {
    String container = warehouse.substring(warehouse.indexOf("//") + 2, warehouse.indexOf('@'));
    String path = warehouse.substring(warehouse.indexOf(".net/") + 5);
    BlobContainerClient blobs =
        new BlobServiceClientBuilder()
            .endpoint("https://" + account + ".blob.core.windows.net")
            .sasToken(sas.startsWith("?") ? sas.substring(1) : sas)
            .buildClient()
            .getBlobContainerClient(container);
    List<BlobItem> items = Lists.newArrayList();
    blobs.listBlobs(new ListBlobsOptions().setPrefix(path + "/catalog"), null).forEach(items::add);
    return items.stream()
        .filter(item -> item.getProperties().getBlobType() != null)
        .collect(
            Collectors.toMap(
                item -> item.getName().substring(path.length() + 1),
                item -> item.getProperties().getBlobType()));
  }

  /** The catalog object is a Block Blob, and its log's segments are Append Blobs. */
  static void assertBlobTypes(String account, String sas, String warehouse) {
    Map<String, BlobType> types = blobTypes(account, sas, warehouse);
    assertThat(types).containsEntry("catalog", BlobType.BLOCK_BLOB);
    List<BlobType> segments =
        types.entrySet().stream()
            .filter(e -> e.getKey().startsWith("catalog.segments/"))
            .filter(e -> e.getKey().contains("/seg-"))
            .map(Map.Entry::getValue)
            .collect(Collectors.toList());
    assertThat(segments).isNotEmpty().containsOnly(BlobType.APPEND_BLOB);
  }
}
