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

import java.util.List;
import java.util.UUID;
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
 * The warnings and errors one logger logs while this is open, in this JVM, where the cluster's
 * tasks run: what a job logs from Iceberg's operators, which an end state would not show. The
 * logger still logs to the console.
 */
final class Warnings implements AutoCloseable {

  private final List<String> events = new CopyOnWriteArrayList<>();
  private final String logger;
  private final AbstractAppender appender;

  private Warnings(Class<?> logged) {
    this.logger = logged.getName();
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

  /** What it has logged so far, a line each: the level and the message. */
  List<String> events() {
    return List.copyOf(events);
  }

  @Override
  public void close() {
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    context.getConfiguration().removeLogger(logger);
    context.updateLoggers();
    appender.stop();
  }
}
