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
package org.apache.iceberg.io.flink;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;

/**
 * The store in which the FileIOCatalogs of a cluster of processes keep their files: the S3 emulator
 * ({@link S3Emulator}) in the build, or a store on real cloud named by {@code flink.it.store}
 * (docs/ENGINE_INTEGRATION.md "Flink on real cloud"; {@code cloud/run.sh}): {@code s3-express} or
 * {@code s3-standard} through {@code S3FileIO}, {@code gcs} through {@code GCSFileIO}, {@code adls}
 * through {@code ADLSFileIO}, every catalog's files under {@code flink.it.store.base}, a prefix of
 * the run's own, which {@link #main} deletes once the run is over. The module's profile of the
 * store puts its SDK bundle on the class path, as a distribution's {@code lib/} would hold it.
 *
 * <p>Credentials come from the environment, which every process inherits from the test JVM, as each
 * store's SDK finds them there (AWS's default chain and {@code AWS_REGION}; Google's application
 * default credentials), but ADLS's SAS, which {@code ADLSFileIO} takes only as a property: the
 * catalogs' properties carry it, from {@code AZURE_STORAGE_SAS_TOKEN}.
 */
final class ProcessStore {

  /** {@code emulator}, or the store on real cloud. */
  static final String NAME = name(System.getProperty("flink.it.store", "emulator"));

  private static SupportsPrefixOperations io = null;
  private static boolean classPathRecorded = false;

  private ProcessStore() {}

  private static String name(String name) {
    switch (name) {
      case "emulator":
      case "s3-express":
      case "s3-standard":
      case "gcs":
      case "adls":
        return name;
      default:
        throw new IllegalArgumentException(
            "flink.it.store is emulator, s3-express, s3-standard, gcs or adls, not " + name);
    }
  }

  private static boolean emulated() {
    return "emulator".equals(NAME);
  }

  /** The prefix of the run's own on the store on real cloud. */
  private static String base() {
    String base = System.getProperty("flink.it.store.base");
    if (base == null || base.isEmpty()) {
      throw new IllegalStateException("flink.it.store " + NAME + " needs flink.it.store.base");
    }
    return base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
  }

  /** A location for {@code store}'s files. */
  static String location(String store) {
    if (emulated()) {
      return S3Emulator.location(store);
    }
    recordClassPath();
    return base() + "/" + store;
  }

  /** What a FileIO needs to reach the store, as a catalog's properties give it. */
  static Map<String, String> properties() {
    if (emulated()) {
      return S3Emulator.properties();
    }
    Map<String, String> properties = new LinkedHashMap<>();
    switch (NAME) {
      case "s3-express":
      case "s3-standard":
        properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        break;
      case "gcs":
        properties.put("io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO");
        break;
      case "adls":
        properties.put("io-impl", "org.apache.iceberg.azure.adlsv2.ADLSFileIO");
        String sas = System.getenv("AZURE_STORAGE_SAS_TOKEN");
        if (sas == null || sas.isEmpty()) {
          throw new IllegalStateException("flink.it.store adls needs AZURE_STORAGE_SAS_TOKEN");
        }
        // abfss://<container>@<account>.dfs.core.windows.net/...: the account's host
        properties.put("adls.sas-token." + URI.create(base()).getHost(), sas);
        break;
      default:
        throw new IllegalStateException(NAME);
    }
    return properties;
  }

  /** The test JVM's own FileIO on the store, for reading what the jobs left. */
  static synchronized SupportsPrefixOperations io() {
    if (emulated()) {
      return S3Emulator.io();
    }
    if (io == null) {
      Map<String, String> properties = properties();
      io =
          (SupportsPrefixOperations)
              CatalogUtil.loadFileIO(properties.get("io-impl"), properties, null);
    }
    return io;
  }

  /**
   * Records the test JVM's class path in the run's directory ({@code store-classpath.txt}), for
   * {@link #main}: once, as a test first uses a store on real cloud.
   */
  private static synchronized void recordClassPath() {
    if (emulated() || classPathRecorded) {
      return;
    }
    try {
      Files.writeString(
          Paths.get(Flinks.DIR, "store-classpath.txt"),
          System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    classPathRecorded = true;
  }

  /**
   * {@code cleanup}: deletes everything a run wrote to its store on real cloud ({@code
   * flink.it.store.base}), in a JVM of its own once the run's has exited ({@code cloud/run.sh}), on
   * the class path that one recorded: a shutdown hook cannot, since the FileIOs' delete pools
   * register hooks of their own.
   */
  public static void main(String[] args) {
    if (args.length != 1 || !"cleanup".equals(args[0]) || emulated()) {
      throw new IllegalArgumentException("usage: -Dflink.it.store=<store on real cloud> cleanup");
    }
    String base = base();
    SupportsPrefixOperations store = io();
    String left;
    if ("adls".equals(NAME)) {
      // ADLSFileIO deletes a prefix as a directory, which a path ending in '/' does not name (the
      // store answers InvalidUri)
      store.deletePrefix(base);
      left = store.newInputFile(base).exists() ? "but the directory is still there" : null;
    } else {
      // the run's own directory: a prefix without its '/' would match a longer name on S3 Standard
      // and GCS (S3FileIO lists one on an S3 Express bucket as the directory it names)
      store.deletePrefix(base + "/");
      long files = 0;
      for (FileInfo ignored : store.listPrefix(base + "/")) {
        files += 1;
      }
      left = files == 0 ? null : "but " + files + " left";
    }
    System.out.println(left == null ? "deleted " + base : "deleted " + base + ", " + left);
    store.close();
  }
}
