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
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

/**
 * The warnings and errors one logger logs while this is open, where the cluster's tasks run: what a
 * job logs from Iceberg's operators, which an end state would not show. On the MiniCluster, this
 * JVM's (the logger still logs to the console); on a cluster of processes, also what each process
 * logged to its file meanwhile.
 */
final class Warnings implements AutoCloseable {

  private final List<String> events = new CopyOnWriteArrayList<>();
  private final String logger;
  private final AbstractAppender appender;
  private final Map<Path, Long> logs = new LinkedHashMap<>();
  private final Pattern line;

  private Warnings(Class<?> logged) {
    this.logger = logged.getName();
    // the cluster's processes log "time level logger [thread]: message" (FlinkProcesses)
    this.line =
        Pattern.compile(
            "^\\S+ (WARN|ERROR) " + Pattern.quote(logged.getSimpleName()) + " \\[[^]]*\\]: (.*)$");
    for (Path log : Flinks.clusterLogs()) {
      logs.put(log, size(log));
    }
    this.appender =
        new AbstractAppender(
            "warnings-" + UUID.randomUUID(), null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.getLevel() + " " + event.getMessage().getFormattedMessage());
          }
        };
    appender.start();
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    Configuration configuration = context.getConfiguration();
    LoggerConfig config = new LoggerConfig(logger, Level.WARN, true);
    config.addAppender(appender, Level.WARN, null);
    configuration.addLogger(logger, config);
    context.updateLoggers();
  }

  /** The warnings {@code logged}'s logger logs from now until {@link #close}. */
  static Warnings of(Class<?> logged) {
    return new Warnings(logged);
  }

  /**
   * What it has logged so far, one each: the level and the message, with the lines a cluster
   * process logged after it that continue it (a stack's frames, tab-indented).
   */
  List<String> events() {
    List<String> all = new ArrayList<>(events);
    // a log that was not there when this opened (the cluster started since) is read whole
    for (Path log : Flinks.clusterLogs()) {
      all.addAll(logged(log, logs.getOrDefault(log, 0L)));
    }
    return all;
  }

  private List<String> logged(Path log, long from) {
    List<String> found = new ArrayList<>();
    if (!Files.exists(log)) {
      return found;
    }
    try (InputStream in = Files.newInputStream(log)) {
      in.skipNBytes(from);
      boolean continuing = false;
      for (String text : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
        Matcher m = line.matcher(text);
        if (m.matches()) {
          found.add(m.group(1) + " " + m.group(2));
          continuing = true;
        } else if (continuing && text.startsWith("\t")) {
          found.set(found.size() - 1, found.get(found.size() - 1) + "\n" + text);
        } else {
          continuing = false;
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return found;
  }

  private static long size(Path log) {
    try {
      return Files.exists(log) ? Files.size(log) : 0;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public void close() {
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    context.getConfiguration().removeLogger(logger);
    context.updateLoggers();
    appender.stop();
  }
}
