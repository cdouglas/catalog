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

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A record's manifest removals matched against a list in one pass. A record names the manifests it
 * removes by their path suffixes under the table's prefix (or by their whole paths, by index in its
 * parent's list), and a path is removed if it ends with one of them. A scan of the list per removed
 * manifest made that O(L x R) for a list of L manifests losing R, on every replica that folds the
 * record, which a merge of a long list makes large: replay's apply (errata D55 (removals scanned
 * per manifest)) and a merge's check (D56 (merge check scanned per manifest)). Here the suffixes
 * are grouped by length, so a path is matched with one set lookup per distinct length.
 */
final class ManifestSuffixes {
  private final Map<Integer, Set<String>> byLength = new HashMap<>();

  private ManifestSuffixes(Collection<String> suffixes) {
    for (String suffix : suffixes) {
      byLength.computeIfAbsent(suffix.length(), k -> new HashSet<>()).add(suffix);
    }
  }

  /** Whether {@code path} ends with one of the suffixes. */
  private boolean endAny(String path) {
    for (Map.Entry<Integer, Set<String>> entry : byLength.entrySet()) {
      int length = entry.getKey();
      if (length <= path.length()
          && entry.getValue().contains(path.substring(path.length() - length))) {
        return true;
      }
    }
    return false;
  }

  /** Removes from {@code paths} each path that ends with one of {@code suffixes}. */
  static void removeEndingWith(List<String> paths, Collection<String> suffixes) {
    if (suffixes.isEmpty()) {
      return;
    }
    if (suffixes.size() == 1) {
      String suffix = suffixes.iterator().next();
      paths.removeIf(path -> path.endsWith(suffix));
      return;
    }
    ManifestSuffixes matcher = new ManifestSuffixes(suffixes);
    paths.removeIf(matcher::endAny);
  }

  /**
   * The first of {@code suffixes} that ends none of {@code paths}, or null if each ends one: the
   * tails of the paths are taken once for each length a suffix has.
   */
  static String firstEndingNone(Collection<String> suffixes, Collection<String> paths) {
    if (suffixes.size() <= 1) {
      for (String suffix : suffixes) {
        if (paths.stream().noneMatch(path -> path.endsWith(suffix))) {
          return suffix;
        }
      }
      return null;
    }
    Map<Integer, Set<String>> tails = new HashMap<>();
    for (String suffix : suffixes) {
      tails.computeIfAbsent(suffix.length(), length -> {
        Set<String> ofLength = new HashSet<>();
        for (String path : paths) {
          if (length <= path.length()) {
            ofLength.add(path.substring(path.length() - length));
          }
        }
        return ofLength;
      });
    }
    for (String suffix : suffixes) {
      if (!tails.get(suffix.length()).contains(suffix)) {
        return suffix;
      }
    }
    return null;
  }
}
