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
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What the engine tests rely on: instances share a store by name, and copies find it again. */
class TestNamedInMemoryAtomicFileIO {

  private final String name = "named-" + UUID.randomUUID();

  @AfterEach
  void drop() {
    NamedInMemoryAtomicFileIO.drop(name);
  }

  private NamedInMemoryAtomicFileIO open() {
    NamedInMemoryAtomicFileIO io = new NamedInMemoryAtomicFileIO();
    io.initialize(Map.of(NamedInMemoryAtomicFileIO.STORE, name));
    return io;
  }

  @Test
  void instancesOfOneNameShareTheStore() {
    NamedInMemoryAtomicFileIO writer = open();
    write(writer, "mem:///a", "x");
    assertThat(read(open(), "mem:///a")).isEqualTo("x");
    writer.close();
    assertThat(read(open(), "mem:///a")).isEqualTo("x");
  }

  @Test
  void aSerializedCopyFindsTheStore() throws Exception {
    NamedInMemoryAtomicFileIO io = open();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(io);
    }
    write(io, "mem:///b", "y");
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      FileIO copy = (FileIO) in.readObject();
      assertThat(copy).isNotSameAs(io);
      assertThat(read(copy, "mem:///b")).isEqualTo("y");
      assertThat(copy.properties()).containsEntry(NamedInMemoryAtomicFileIO.STORE, name);
    }
  }

  @Test
  void aDroppedNameStartsEmpty() {
    write(open(), "mem:///c", "z");
    NamedInMemoryAtomicFileIO.drop(name);
    assertThat(open().newInputFile("mem:///c").exists()).isFalse();
  }

  @Test
  void anInstanceNeedsAName() {
    assertThatThrownBy(() -> new NamedInMemoryAtomicFileIO().initialize(Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(NamedInMemoryAtomicFileIO.STORE);
  }

  private static void write(FileIO io, String path, String text) {
    try (PositionOutputStream out = io.newOutputFile(path).createOrOverwrite()) {
      out.write(text.getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String read(FileIO io, String path) {
    try (InputStream in = io.newInputFile(path).newStream()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
