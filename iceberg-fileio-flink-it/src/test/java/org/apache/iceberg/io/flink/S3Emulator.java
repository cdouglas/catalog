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

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * An S3 store that separate processes share: versitygw on a tmpfs, the emulator fileio's S3 suites
 * run against (iceberg-fileio-catalog's {@code VersityGwContainer}, at the same tag, whose
 * conditional writes {@code VersityGwEmulatorCanaries} checks), in a container started on first
 * use, with one bucket. It has no appends, so a catalog's log on it commits by replacing its
 * object. Every process reaches it by the properties alone ({@link #properties()}), as an engine's
 * catalog configuration gives them.
 */
final class S3Emulator {

  private static final String IMAGE = "versity/versitygw:v1.9.0";
  private static final String ACCESS_KEY = "fileio-catalog";
  private static final String SECRET_KEY = "fileio-catalog-secret";
  private static final int PORT = 7070;

  private static GenericContainer<?> container = null;
  private static URI endpoint = null;
  private static String bucket = null;
  private static S3FileIO io = null;

  private S3Emulator() {}

  @SuppressWarnings("resource")
  private static synchronized void start() {
    if (container == null) {
      GenericContainer<?> started =
          new GenericContainer<>(DockerImageName.parse(IMAGE))
              .withExposedPorts(PORT)
              .withEnv("ROOT_ACCESS_KEY", ACCESS_KEY)
              .withEnv("ROOT_SECRET_KEY", SECRET_KEY)
              .withTmpFs(Map.of("/data", "rw"))
              .withCommand("posix", "/data")
              // any HTTP answer (an unauthenticated request gets 403) means it is serving
              .waitingFor(Wait.forHttp("/").forPort(PORT).forStatusCodeMatching(code -> code > 0));
      started.start();
      endpoint = URI.create("http://" + started.getHost() + ":" + started.getMappedPort(PORT));
      bucket = "flink-it-" + UUID.randomUUID().toString().substring(0, 8);
      try (S3Client s3 =
          S3Client.builder()
              .endpointOverride(endpoint)
              .region(Region.US_EAST_1)
              .forcePathStyle(true)
              .credentialsProvider(
                  StaticCredentialsProvider.create(
                      AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
              .build()) {
        s3.createBucket(b -> b.bucket(bucket));
      }
      container = started;
    }
  }

  /** A location for {@code store}'s files in the bucket. */
  static String location(String store) {
    start();
    return "s3://" + bucket + "/" + store;
  }

  /** The test JVM's own FileIO on the store, for reading what the jobs left. */
  static synchronized S3FileIO io() {
    if (io == null) {
      S3FileIO opened = new S3FileIO();
      opened.initialize(properties());
      io = opened;
    }
    return io;
  }

  /** What an S3FileIO needs to reach the emulator, as a catalog's properties give it. */
  static Map<String, String> properties() {
    start();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
    properties.put("s3.endpoint", endpoint.toString());
    properties.put("s3.path-style-access", "true");
    properties.put("s3.access-key-id", ACCESS_KEY);
    properties.put("s3.secret-access-key", SECRET_KEY);
    properties.put("client.region", "us-east-1");
    return properties;
  }
}
