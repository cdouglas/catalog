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
package org.apache.iceberg.io.spark;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * What every scenario class runs under. Once the last class has run, the session stops, before the
 * JVM's shutdown: on a local cluster, an executor its worker kills as the JVM shuts down is one
 * the master would start again on a worker that can no longer start one.
 *
 * <p>On a local cluster it also fails a class whose jobs left an {@code S3FileIO} open that
 * nothing holds, as flink-it's processes check (docs/ICEBERG_ISSUES.md C38): once the class has
 * run, the test JVM and each executor collect their garbage and run their finalizers, and an
 * {@code S3FileIO} reached so, made in that process, warns with the stack that made it. One that
 * came to an executor in a task (a table's FileIO, deserialized) has no such stack and is silent.
 */
final class SessionChecks implements BeforeAllCallback, AfterAllCallback {

  private static final ExtensionContext.Namespace NAMESPACE =
      ExtensionContext.Namespace.create(SessionChecks.class);
  private static final String UNCLOSED = "WARN Unclosed S3FileIO instance";

  @Override
  public void beforeAll(ExtensionContext context) {
    // closed when the root context closes: after every class of the run
    context
        .getRoot()
        .getStore(NAMESPACE)
        .getOrComputeIfAbsent("session", key -> (AutoCloseable) Lakes::stop, AutoCloseable.class);
    if (Lakes.CLUSTER) {
      context.getStore(NAMESPACE).put(Warnings.class, new Warnings());
    }
  }

  @Override
  public void afterAll(ExtensionContext context) {
    Warnings warnings = context.getStore(NAMESPACE).remove(Warnings.class, Warnings.class);
    if (warnings == null) {
      return;
    }
    try {
      Lakes.collectGarbage();
      List<String> unclosed =
          warnings.events().stream().filter(event -> event.startsWith(UNCLOSED)).toList();
      assertThat(unclosed)
          .as("S3FileIOs left open by %s (docs/ICEBERG_ISSUES.md C38)", context.getDisplayName())
          .isEmpty();
    } finally {
      warnings.close();
    }
  }

  /**
   * What {@link S3FileIO}'s logger logs at WARN and above while this is open: in the test JVM, and
   * in each executor's log (its stderr in the worker's directory for the session's application).
   */
  private static final class Warnings implements AutoCloseable {
    // the executors log "time level logger [thread]: message" (Lakes)
    private static final Pattern LINE =
        Pattern.compile("^\\S+ (WARN|ERROR) S3FileIO \\[[^]]*\\]: (.*)$");

    private final List<String> events = new CopyOnWriteArrayList<>();
    private final Map<Path, Long> logs = new LinkedHashMap<>();
    private final AbstractAppender appender;

    Warnings() {
      for (Path log : executorLogs()) {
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
      LoggerConfig config = new LoggerConfig(S3FileIO.class.getName(), Level.WARN, true);
      config.addAppender(appender, Level.WARN, null);
      configuration.addLogger(S3FileIO.class.getName(), config);
      context.updateLoggers();
    }

    /** What it has logged so far: the level and message, with a stack's lines that follow. */
    List<String> events() {
      List<String> all = new ArrayList<>(events);
      // an executor's log that was not there when this opened (one started since) is read whole
      for (Path log : executorLogs()) {
        all.addAll(logged(log, logs.getOrDefault(log, 0L)));
      }
      return all;
    }

    private static List<String> logged(Path log, long from) {
      List<String> found = new ArrayList<>();
      try (InputStream in = Files.newInputStream(log)) {
        in.skipNBytes(from);
        boolean continuing = false;
        for (String text : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
          Matcher m = LINE.matcher(text);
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

    /** The executors' logs of the session's application, as its workers keep them. */
    private static List<Path> executorLogs() {
      String id = Lakes.spark().sparkContext().applicationId();
      Path app = Path.of(System.getenv("SPARK_HOME"), "work", id);
      if (!Files.isDirectory(app)) {
        return List.of();
      }
      try (Stream<Path> executors = Files.list(app)) {
        return executors.map(dir -> dir.resolve("stderr")).filter(Files::exists).toList();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private static long size(Path log) {
      try {
        return Files.size(log);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public void close() {
      LoggerContext context = (LoggerContext) LogManager.getContext(false);
      context.getConfiguration().removeLogger(S3FileIO.class.getName());
      context.updateLoggers();
      appender.stop();
    }
  }
}
