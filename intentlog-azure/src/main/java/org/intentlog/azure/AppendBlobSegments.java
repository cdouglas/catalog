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
package org.intentlog.azure;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.intentlog.segments.SegmentStore;

/**
 * A segmented log's segments on Azure Append Blobs (docs/LOG_SEGMENTS.md): each segment an Append
 * Blob, appended blind (Append Block with no condition, its reply's offset and committed block
 * count the frame's place and index), read from an offset, listed and deleted by the sweep.
 * Failures keep their meaning: {@link AppendBlobStore.Full} (the block limit) and {@link
 * AppendBlobStore.NotFound} are nothing landed; {@link AppendBlobStore.Throttled}, that it may
 * have.
 */
public final class AppendBlobSegments implements SegmentStore {

  private final AppendBlobStore store;

  public AppendBlobSegments(AppendBlobStore store) {
    this.store = store;
  }

  @Override
  public boolean create(String name) {
    try {
      return store.createAppendBlob(name, Map.of());
    } catch (AppendBlobStore.Refused e) {
      throw new Refused(e.getMessage(), e);
    } catch (AppendBlobStore.Throttled e) {
      throw new Throttled(e.getMessage(), e);
    }
  }

  @Override
  public Appended append(String name, byte[] frame) {
    try {
      AppendBlobStore.Landed landed = store.appendBlockCounted(name, frame);
      return new Appended(landed.offset(), landed.blocks());
    } catch (AppendBlobStore.Full e) {
      throw new Full(e.getMessage());
    } catch (AppendBlobStore.NotFound e) {
      throw new NotFound(e.getMessage());
    } catch (AppendBlobStore.Refused e) {
      throw new Refused(e.getMessage(), e);
    } catch (AppendBlobStore.Throttled e) {
      throw new Throttled(e.getMessage(), e);
    }
  }

  @Override
  public Segment read(String name, long from) {
    AppendBlobStore.Blob b = store.read(name, from);
    return b == null ? null : new Segment(b.bytes(), b.length(), b.blocks());
  }

  @Override
  public void delete(String name) {
    store.delete(name);
  }

  @Override
  public List<String> list(String prefix) {
    List<String> names = new ArrayList<>();
    for (AppendBlobStore.Entry e : store.list(prefix)) {
      names.add(e.name());
    }
    return names;
  }

  @Override
  public String location(String name) {
    return store.location(name);
  }

  @Override
  public String nameAt(String location) {
    return store.nameAt(location);
  }

  @Override
  public long maxBlocks() {
    return store.maxBlocks();
  }

  /**
   * The record limit a segment is installed with by default (provisional, errata D14): 5,000, not
   * the blob's 50,000 blocks. Azure's reads of an Append Blob slow as it gains blocks while appends
   * land on it: catalog-bench's w1 on Azure Standard (campaign w1segk, 2026-12-05) had each commit's
   * three reads of its segment grow from ~100 ms to ~480 ms through a run at 64 writers' ~270
   * appends a second, at a constant size; with segments of 5,000 records they stayed at ~95 ms, and
   * the log took 300 commits a second where it took 189, and 531 where it took 175. At 1,000 a
   * second a segment of 5,000 lasts 5 s: its Install, one conditional append to the catalog
   * object, is cheap beside that.
   */
  @Override
  public long defaultLimit() {
    return Math.min(maxBlocks(), DEFAULT_LIMIT);
  }

  /** {@link #defaultLimit}'s value where the store allows it. */
  public static final long DEFAULT_LIMIT = 5_000;

  @Override
  public long maxBlockBytes() {
    return store.maxBlockBytes();
  }

  @Override
  public long maxSegmentBytes() {
    return store.maxBlobBytes();
  }
}
