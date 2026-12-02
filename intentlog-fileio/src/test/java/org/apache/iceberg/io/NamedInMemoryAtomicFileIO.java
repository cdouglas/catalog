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
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * An {@link InMemoryAtomicFileIO} that an engine can load by name ({@code io-impl}), as it loads a
 * cloud FileIO from a catalog's properties: every instance whose property {@link #STORE} names the
 * same store reads and writes that one store, which lives as long as the JVM or until {@link
 * #drop}. A copy made by Java serialization (a table shipped to an executor) is the store's name,
 * so it finds the store again in the same JVM. Closing an instance leaves the store to the others.
 */
public class NamedInMemoryAtomicFileIO
    implements SupportsAtomicOperations, SupportsPrefixOperations {

  /** The property that names the store. */
  public static final String STORE = "in-memory-atomic.store";

  private static final Map<String, InMemoryAtomicFileIO> STORES = new ConcurrentHashMap<>();

  private String name;
  private transient volatile InMemoryAtomicFileIO store;

  /** The no-arg constructor an engine loads by name; {@link #initialize} names the store. */
  public NamedInMemoryAtomicFileIO() {}

  /** The store named {@code name}, made empty if there is none. */
  public static InMemoryAtomicFileIO store(String name) {
    return STORES.computeIfAbsent(name, n -> new InMemoryAtomicFileIO());
  }

  /** Forgets the store named {@code name}: instances that held it keep it, new ones start empty. */
  public static void drop(String name) {
    STORES.remove(name);
  }

  @Override
  public void initialize(Map<String, String> properties) {
    String named = properties.get(STORE);
    Preconditions.checkArgument(
        named != null && !named.isEmpty(), "%s must name the in-memory store", STORE);
    this.name = named;
    this.store = store(named);
  }

  private InMemoryAtomicFileIO io() {
    InMemoryAtomicFileIO io = store;
    if (io == null) {
      Preconditions.checkState(name != null, "Not initialized: %s names the store", STORE);
      io = store(name);
      store = io;
    }
    return io;
  }

  @Override
  public Map<String, String> properties() {
    return name == null ? ImmutableMap.of() : ImmutableMap.of(STORE, name);
  }

  @Override
  public InputFile newInputFile(String path) {
    return io().newInputFile(path);
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    return io().newInputFile(path, length);
  }

  @Override
  public OutputFile newOutputFile(String path) {
    return io().newOutputFile(path);
  }

  @Override
  public AtomicOutputFile newOutputFile(InputFile replace) {
    return io().newOutputFile(replace);
  }

  @Override
  public void deleteFile(String path) {
    io().deleteFile(path);
  }

  @Override
  public boolean supportsAppend() {
    return io().supportsAppend();
  }

  @Override
  public boolean supportsAppend(String location) {
    return io().supportsAppend(location);
  }

  @Override
  public long maxAppendBytes(String location) {
    return io().maxAppendBytes(location);
  }

  @Override
  public boolean readsRecordVersion() {
    return io().readsRecordVersion();
  }

  @Override
  public Iterable<FileInfo> listPrefix(String prefix) {
    return io().listPrefix(prefix);
  }

  @Override
  public void deletePrefix(String prefix) {
    io().deletePrefix(prefix);
  }

  @Override
  public void close() {
    // the store outlives any one instance
  }
}
