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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * The in-memory store the fuzzers run on, against the atomic-operations contract the cloud stores
 * pass: what it lets a writer do, they must too. Each FileIO a test makes is the same store, as a
 * cloud store's clients share one bucket. As GCS's, its reads record no version by default; the
 * nested suites run it as S3's and ADLS's, whose reads record the version they find, binding the
 * version as a stream opens and at its first read.
 */
class TestInMemoryAtomicFileIOContract extends SupportsAtomicOperationsContractTest {
  private final InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();

  @Nested
  class RecordingReads extends SupportsAtomicOperationsContractTest {
    private final InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();

    RecordingReads() {
      store.setReadsRecordVersion(true);
    }

    @Override
    protected SupportsAtomicOperations newFileIO() {
      return store;
    }

    @Override
    protected String randomLocation(String slug) {
      return "mem:///contract/" + randomSlug(slug);
    }
  }

  /** With appends capped, as Azure caps an AppendBlock (InMemoryAtomicFileIO.limitAppendBytes). */
  @Nested
  class CappedAppends extends SupportsAtomicOperationsContractTest {
    private final InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();

    CappedAppends() {
      store.limitAppendBytes(1024);
    }

    @Override
    protected SupportsAtomicOperations newFileIO() {
      return store;
    }

    @Override
    protected String randomLocation(String slug) {
      return "mem:///contract/" + randomSlug(slug);
    }
  }

  @Nested
  class RecordingPinnedReads extends SupportsAtomicOperationsContractTest {
    private final InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();

    RecordingPinnedReads() {
      store.setReadsRecordVersion(true);
      store.readMode(InMemoryAtomicFileIO.ReadMode.PINNED);
    }

    @Override
    protected SupportsAtomicOperations newFileIO() {
      return store;
    }

    @Override
    protected String randomLocation(String slug) {
      return "mem:///contract/" + randomSlug(slug);
    }
  }

  /**
   * Keeping only live versions' bytes ({@link InMemoryAtomicFileIO#keepOnlyLiveBytes}), as the
   * benchmark's latency model does: a file keeps its version's tag, and a read of a superseded
   * version fails as stale.
   */
  @Nested
  class LiveBytesOnly extends SupportsAtomicOperationsContractTest {
    private final InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();

    LiveBytesOnly() {
      store.keepOnlyLiveBytes();
    }

    @Override
    protected SupportsAtomicOperations newFileIO() {
      return store;
    }

    /**
     * A file that looked up a version a write then superseded keeps its length, and its read fails
     * as stale, where the default store serves the version's bytes; a read of the live version
     * through it, before the write, served them. An unpinned GET ({@link
     * InMemoryAtomicFileIO.ReadMode#LIVE}) still serves the live version.
     */
    @Test
    void aSupersededVersionIsReadAsStaleAndLookedUpByItsTag() throws IOException {
      InMemoryAtomicFileIO keeping = new InMemoryAtomicFileIO();
      for (InMemoryAtomicFileIO io : List.of(store, keeping)) {
        String loc = randomLocation("tag");
        byte[] first = payload(1, 1024);
        InputFile created = writeCas(io, io.newInputFile(loc), first);
        InputFile looked = io.newInputFile(loc);
        assertThat(looked.getLength()).isEqualTo(first.length);
        assertThat(readAll(looked)).isEqualTo(first);
        assertThat(readAll(created)).isEqualTo(first);

        byte[] second = payload(2, 2048);
        writeCas(io, looked, second);
        assertThat(looked.getLength()).isEqualTo(first.length);
        assertThat(created.exists()).isTrue();
        if (io == store) {
          assertThatThrownBy(() -> readAll(looked))
              .isInstanceOf(SupportsAtomicOperations.StaleReadException.class);
          assertThatThrownBy(() -> readAll(created))
              .isInstanceOf(SupportsAtomicOperations.StaleReadException.class);
          io.readMode(InMemoryAtomicFileIO.ReadMode.LIVE);
          assertThat(readAll(looked)).as("an unpinned GET").isEqualTo(second);
          io.readMode(InMemoryAtomicFileIO.ReadMode.OPEN);
        } else {
          assertThat(readAll(looked)).as("the default store").isEqualTo(first);
        }
        assertThat(readAll(io.newInputFile(loc))).isEqualTo(second);
      }
    }

    /** A spliced read serves a superseded version's bytes, which the mode does not keep. */
    @Test
    void aSplicedReadCannotBeOn() {
      assertThatThrownBy(() -> store.readMode(InMemoryAtomicFileIO.ReadMode.SPLICE))
          .isInstanceOf(IllegalStateException.class);
      InMemoryAtomicFileIO splicing = new InMemoryAtomicFileIO();
      splicing.readMode(InMemoryAtomicFileIO.ReadMode.SPLICE);
      assertThatThrownBy(() -> splicing.keepOnlyLiveBytes())
          .isInstanceOf(IllegalStateException.class);
    }

    /**
     * Files bound to versions writes superseded (by a lookup, by a read, by the write that made
     * them) hold none of their bytes, where the default store's hold each; the live version's are
     * the store's.
     */
    @Test
    void filesOfSupersededVersionsHoldNoBytes() throws Exception {
      InMemoryAtomicFileIO keeping = new InMemoryAtomicFileIO();
      for (InMemoryAtomicFileIO io : List.of(store, keeping)) {
        io.recordHistory(false);
        String loc = randomLocation("held");
        List<InputFile> held = new ArrayList<>();
        List<WeakReference<byte[]>> versions = new ArrayList<>();
        InputFile last = io.newInputFile(loc);
        for (int i = 0; i < 8; i++) {
          last = writeCas(io, last, payload(10 + i, 64 * 1024));
          versions.add(io.liveBytesWeakly(loc));
          InputFile looked = io.newInputFile(loc);
          looked.getLength();
          InputFile read = io.newInputFile(loc);
          readAll(read);
          held.addAll(List.of(last, looked, read));
        }
        List<WeakReference<byte[]>> superseded = versions.subList(0, versions.size() - 1);
        for (int i = 0; i < 50 && superseded.stream().anyMatch(ref -> ref.get() != null); i++) {
          System.gc();
          Thread.sleep(20);
        }
        if (io == store) {
          assertThat(superseded).allMatch(ref -> ref.get() == null);
        } else {
          assertThat(superseded).as("the default store").allMatch(ref -> ref.get() != null);
        }
        assertThat(versions.get(versions.size() - 1).get()).as("the live version").isNotNull();
        Reference.reachabilityFence(held);
      }
    }

    private InputFile writeCas(InMemoryAtomicFileIO io, InputFile replace, byte[] bytes)
        throws IOException {
      AtomicOutputFile out = io.newOutputFile(replace);
      CAS token = out.prepare(() -> new ByteArrayInputStream(bytes), AtomicOutputFile.Strategy.CAS);
      return out.writeAtomic(token, () -> new ByteArrayInputStream(bytes));
    }

    private byte[] payload(long seed, int length) {
      byte[] bytes = new byte[length];
      new java.util.Random(seed).nextBytes(bytes);
      return bytes;
    }

    private byte[] readAll(InputFile file) throws IOException {
      try (SeekableInputStream in = file.newStream()) {
        return in.readAllBytes();
      }
    }

    @Override
    protected String randomLocation(String slug) {
      return "mem:///contract/" + randomSlug(slug);
    }
  }

  /** As {@link LiveBytesOnly}, on a store whose reads record their version (S3's, ADLS's). */
  @Nested
  class RecordingLiveBytesOnly extends SupportsAtomicOperationsContractTest {
    private final InMemoryAtomicFileIO store = new InMemoryAtomicFileIO();

    RecordingLiveBytesOnly() {
      store.setReadsRecordVersion(true);
      store.keepOnlyLiveBytes();
    }

    @Override
    protected SupportsAtomicOperations newFileIO() {
      return store;
    }

    @Override
    protected String randomLocation(String slug) {
      return "mem:///contract/" + randomSlug(slug);
    }
  }

  @Override
  protected SupportsAtomicOperations newFileIO() {
    return store;
  }

  @Override
  protected String randomLocation(String slug) {
    return "mem:///contract/" + randomSlug(slug);
  }
}
