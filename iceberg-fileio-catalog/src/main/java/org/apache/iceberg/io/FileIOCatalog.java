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

import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.LocationUtil;
import org.intentlog.fileio.AtomicFileLog;

/**
 * A catalog kept in one object of a store with conditional writes ({@link
 * SupportsAtomicOperations}: S3, S3 Express, GCS, ADLS), beside its tables' files: a {@link
 * LogCatalog} over an {@link AtomicFileLog}. The object is at {@code <warehouse>/catalog} unless
 * the catalog is given a location; the store is the catalog's FileIO ({@code io-impl}), which the
 * catalog closes when it is closed, unless it was given one. A table without a location of its own
 * goes under its namespace's, {@code <warehouse>/<levels...>/<table>}; the catalog refuses a
 * namespace, or such a table, whose location would be the object's or under it (at the default
 * location, the top-level namespace {@code catalog}), as a store with directories (ADLS with a
 * hierarchical namespace) cannot hold a path as a file and a directory at once.
 *
 * <p>Configuration (with {@link LogCatalogProperties} for how commits append and compact):
 *
 * <ul>
 *   <li>{@code fileio.catalog.inline}: inline table metadata (default false)
 *   <li>{@code fileio.catalog.inline.manifests}: inline manifest lists too (default false)
 *   <li>{@code fileio.catalog.inline.max.update.size}: the largest inline table update, in bytes
 *   <li>{@code fileio.catalog.log}: {@code atomic-file} (the default: the one object); {@code
 *       azure-append}, a segmented log: the catalog object at {@code <warehouse>/catalog}, its
 *       segments Azure Append Blobs where the catalog object says, which its creator set from
 *       {@code fileio.catalog.log.location}, or by default beside the object (docs/LOG_SEGMENTS.md
 *       D13, docs/AZURE_LOG.md "Configuration"; {@link AzureLogs}), whose catalog object a
 *       FileIO the catalog loads keeps as a Block Blob ({@link #ioProperties}); or {@code kafka},
 *       a stream log: the catalog object at {@code <warehouse>/catalog}, its records in the Kafka
 *       topic the catalog object names, on the cluster {@code
 *       fileio.catalog.log.kafka.bootstrap.servers} (docs/KAFKA_LOG.md "Configuration"; {@link
 *       KafkaLogs})
 * </ul>
 */
public class FileIOCatalog extends LogCatalog {

  private String catalogLocation;
  private SupportsAtomicOperations fileIO;

  /**
   * The constructor an engine loads the catalog with by name ({@code catalog-impl}: Iceberg's
   * {@code CatalogUtil} calls a public no-arg one); {@link #initialize} then opens the catalog at
   * {@code <warehouse>/catalog} in the FileIO {@code io-impl} names.
   */
  public FileIOCatalog() {
    super("fileio", Maps.newHashMap());
  }

  /**
   * A catalog in the object at {@code catalogLocation} of {@code fileIO}, which also holds its
   * tables' files. {@link #initialize} completes it, and creates the object if it does not exist.
   */
  public FileIOCatalog(
      String catalogName,
      String catalogLocation,
      SupportsAtomicOperations fileIO,
      Map<String, String> catalogProperties) {
    super(catalogName, catalogProperties);
    this.catalogLocation = catalogLocation;
    this.fileIO = fileIO;
  }

  /**
   * The FileIO {@code io-impl} names, which must support atomic operations: the catalog's log is
   * an object of it that commits by conditional writes. One that does not is closed and refused.
   */
  private static SupportsAtomicOperations loadAtomicFileIO(Map<String, String> properties) {
    String impl = properties.get(CatalogProperties.FILE_IO_IMPL);
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(impl),
        "Cannot initialize FileIOCatalog: %s must name a FileIO with atomic operations "
            + "(org.apache.iceberg.aws.s3.S3FileIO, org.apache.iceberg.gcp.gcs.GCSFileIO, "
            + "org.apache.iceberg.azure.adlsv2.ADLSFileIO)",
        CatalogProperties.FILE_IO_IMPL);
    FileIO io = CatalogUtil.loadFileIO(impl, ioProperties(properties), null);
    if (io instanceof SupportsAtomicOperations) {
      return (SupportsAtomicOperations) io;
    }
    io.close();
    throw new IllegalArgumentException(
        String.format(
            "Cannot initialize FileIOCatalog: %s=%s has no atomic operations (%s)",
            CatalogProperties.FILE_IO_IMPL, impl, SupportsAtomicOperations.class.getName()));
  }

  /**
   * The properties the catalog loads its FileIO with: its own, and, on a segmented log ({@code
   * azure-append}), the ADLS FileIO's blob type {@code block-blob} unless they name one: the
   * catalog object is then a Block Blob that each change replaces with one conditional Put Blob, on
   * any account (errata D58 (Block Blob catalog object)).
   */
  static Map<String, String> ioProperties(Map<String, String> properties) {
    if (!LogCatalogProperties.log(properties).equals(LogCatalogProperties.LOG_AZURE_APPEND)
        || properties.containsKey(LogCatalogProperties.ADLS_ATOMIC_BLOB_TYPE)) {
      return properties;
    }
    Map<String, String> withBlockBlobs = Maps.newHashMap(properties);
    withBlockBlobs.put(LogCatalogProperties.ADLS_ATOMIC_BLOB_TYPE,
        LogCatalogProperties.ADLS_BLOCK_BLOB);
    return withBlockBlobs;
  }

  @Override
  protected void openLog(Map<String, String> properties) {
    if (null == catalogLocation) {
      String warehouseLocation = properties.get(CatalogProperties.WAREHOUSE_LOCATION);
      Preconditions.checkArgument(
          !Strings.isNullOrEmpty(warehouseLocation),
          "Cannot initialize FileIOCatalog because warehousePath must not be null or empty");
      catalogLocation = LocationUtil.stripTrailingSlash(warehouseLocation) + "/catalog";
    }
    if (null == fileIO) {
      fileIO = loadAtomicFileIO(properties);
      closeWithCatalog(fileIO);
    }
    if (LogCatalogProperties.log(properties).equals(LogCatalogProperties.LOG_AZURE_APPEND)) {
      // a segmented log (docs/LOG_SEGMENTS.md): the catalog object here, its segments on Append
      // Blobs; the tables' files stay in the FileIO
      open(AzureLogs.open(fileIO, catalogLocation, properties), fileIO);
      return;
    }
    if (LogCatalogProperties.log(properties).equals(LogCatalogProperties.LOG_KAFKA)) {
      // a stream log (docs/KAFKA_LOG.md): the catalog object here, its records in a Kafka topic;
      // the tables' files stay in the FileIO
      KafkaLogs.Opened kafka = KafkaLogs.open(fileIO, catalogLocation, properties);
      closeWithCatalog(kafka.store()::close);
      open(kafka.log(), fileIO);
      return;
    }
    open(new AtomicFileLog(fileIO, catalogLocation, LogCatalogProperties.readLookup(properties)),
        fileIO);
  }

  /**
   * Its properties, with its warehouse, and its FileIO's class and properties: what it loads by
   * name with. Null if its object is not at {@code <warehouse>/catalog}, which no property names,
   * or its FileIO does not expose its properties, without which it cannot be loaded again.
   */
  @Override
  protected Map<String, String> byNameProperties() {
    String suffix = "/catalog";
    if (catalogLocation == null || fileIO == null || !catalogLocation.endsWith(suffix)) {
      return null;
    }
    Map<String, String> ioProperties;
    try {
      ioProperties = fileIO.properties();
    } catch (UnsupportedOperationException e) {
      return null;
    }
    Map<String, String> byName = Maps.newHashMap(ioProperties);
    byName.putAll(properties());
    byName.put(
        CatalogProperties.WAREHOUSE_LOCATION,
        catalogLocation.substring(0, catalogLocation.length() - suffix.length()));
    byName.put(CatalogProperties.FILE_IO_IMPL, fileIO.getClass().getName());
    return byName;
  }

  /** The catalog object's location: {@code <warehouse>/catalog}, unless it was given another. */
  @Override
  protected String catalogObjectLocation() {
    return catalogLocation;
  }
}
