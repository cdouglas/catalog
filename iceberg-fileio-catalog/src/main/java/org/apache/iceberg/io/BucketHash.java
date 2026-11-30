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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import org.apache.iceberg.util.BucketUtil;

/**
 * How a conflict encoding hashes refs and partitions into buckets (catalog.proto {@code
 * BucketHash}), named by the catalog's first record with its bucket counts, so every reader
 * buckets alike (S1) and a later hash is a new name.
 */
enum BucketHash {
  /** No hash: an encoding that buckets nothing. */
  NONE,
  /**
   * Iceberg's bucket hash: Murmur3 x86 32-bit with seed 0 (the table spec's Appendix B; {@link
   * BucketUtil}). A ref's bucket is Iceberg's bucket transform of its name as a string, {@code
   * (murmur3(utf8(name)) & 0x7fffffff) % n}; a partition's is the same over its spec id (4 bytes,
   * little-endian) followed by each value's single-value serialization, each after its length (4
   * bytes, little-endian).
   */
  MURMUR3_X86_32;

  /** Its number in catalog.proto. */
  int number() {
    return ordinal();
  }

  /**
   * The hash numbered {@code number} in catalog.proto.
   *
   * @throws IllegalStateException if this build does not know it: a catalog that buckets by it
   *     cannot be replayed here
   */
  static BucketHash of(int number) {
    BucketHash[] hashes = values();
    if (number < 0 || number >= hashes.length) {
      throw new IllegalStateException("Unknown bucket hash: " + number);
    }
    return hashes[number];
  }

  /** The bucket, of {@code buckets}, of the ref named {@code ref}. */
  int bucket(String ref, int buckets) {
    return bucket(hash(ref), buckets);
  }

  /**
   * The bucket, of {@code buckets}, of the partition of spec {@code specId} whose values (each
   * non-null, in Iceberg's single-value serialization) are {@code values}.
   */
  int bucket(int specId, List<ByteBuffer> values, int buckets) {
    int length = Integer.BYTES;
    for (ByteBuffer value : values) {
      length += Integer.BYTES + value.remaining();
    }
    ByteBuffer bytes = ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
    bytes.putInt(specId);
    for (ByteBuffer value : values) {
      bytes.putInt(value.remaining());
      bytes.put(value.duplicate());
    }
    bytes.flip();
    return bucket(hash(bytes), buckets);
  }

  private int hash(String ref) {
    check();
    return BucketUtil.hash(ref);
  }

  private int hash(ByteBuffer bytes) {
    check();
    return BucketUtil.hash(bytes);
  }

  private void check() {
    if (this == NONE) {
      throw new IllegalStateException("No bucket hash: the encoding buckets nothing");
    }
  }

  private static int bucket(int hash, int buckets) {
    return (hash & Integer.MAX_VALUE) % buckets;
  }
}
