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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A Flink cluster of separate processes on this host, as Flink's {@code start-cluster.sh} starts a
 * standalone session cluster: a JobManager and TaskManagers, each a JVM of its own, started from
 * Flink's entry points with the memory settings Flink's scripts compute ({@code BashJavaUtils}).
 * Their class path is the test's, as a distribution's {@code lib/} holds Flink, Iceberg's runtime
 * jar and this catalog's beside it (and the tests' own classes, as a job's jar would bring its
 * functions). Jobs go to it over REST, as to the MiniCluster, so every job graph, split, record,
 * commit message and checkpoint crosses process boundaries, and each process opens its catalogs
 * from their properties alone. Each process logs to a file of its own in {@code dir}.
 */
final class FlinkProcesses implements AutoCloseable {

  private static final String RESULT = "BASH_JAVA_UTILS_EXEC_RESULT:";

  private final Path dir;
  private final String classPath;
  private final List<Process> processes = new ArrayList<>();
  private final List<Path> logs = new ArrayList<>();
  private final List<Path> outs = new ArrayList<>();
  private final URI rest;

  private FlinkProcesses(Path dir, int restPort) {
    this.dir = dir;
    this.classPath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    this.rest = URI.create("http://127.0.0.1:" + restPort);
  }

  /** Each process's log file. */
  List<Path> logs() {
    return List.copyOf(logs);
  }

  /** The cluster's REST endpoint, to which jobs are sent. */
  URI rest() {
    return rest;
  }

  /**
   * Starts a JobManager and {@code taskManagers} TaskManagers of {@code slots} slots each, and
   * returns once every TaskManager has registered.
   */
  static FlinkProcesses start(Path dir, int taskManagers, int slots) {
    int rpcPort = freePort();
    int restPort = freePort();
    FlinkProcesses cluster = new FlinkProcesses(dir, restPort);
    try {
      Files.createDirectories(dir);
      // each cluster's processes log afresh (log4j appends to a file that is there)
      try (var old = Files.newDirectoryStream(dir, "*.{log,out}")) {
        for (Path file : old) {
          Files.delete(file);
        }
      }
      Files.writeString(
          dir.resolve("config.yaml"),
          String.join(
              "\n",
              "jobmanager.rpc.address: 127.0.0.1",
              "jobmanager.rpc.port: " + rpcPort,
              "jobmanager.bind-host: 127.0.0.1",
              "taskmanager.bind-host: 127.0.0.1",
              "taskmanager.host: 127.0.0.1",
              "rest.address: 127.0.0.1",
              "rest.bind-address: 127.0.0.1",
              "rest.port: " + restPort,
              "jobmanager.memory.process.size: 768m",
              "taskmanager.memory.process.size: 1280m",
              "taskmanager.memory.managed.size: 128m",
              "taskmanager.numberOfTaskSlots: " + slots,
              // a job's slots spread over the TaskManagers, so its tasks exchange records and
              // commit messages between processes too (Flink fills one TaskManager first)
              "taskmanager.load-balance.mode: SLOTS",
              "parallelism.default: 2",
              // the tests' classes are on every process's class path, as lib/ holds a connector
              "classloader.check-leaked-classloader: false",
              ""));
      Files.writeString(
          dir.resolve("log4j2.properties"),
          String.join(
              "\n",
              "rootLogger.level = info",
              "rootLogger.appenderRef.file.ref = file",
              "appender.file.type = File",
              "appender.file.name = file",
              "appender.file.fileName = ${sys:log.file}",
              "appender.file.layout.type = PatternLayout",
              "appender.file.layout.pattern = %d{HH:mm:ss.SSS} %p %c{1} [%t]: %m%n",
              ""));
      cluster.launch(
          "jobmanager",
          "GET_JM_RESOURCE_PARAMS",
          "org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint");
      for (int i = 0; i < taskManagers; i++) {
        cluster.launch(
            "taskmanager-" + i,
            "GET_TM_RESOURCE_PARAMS",
            "org.apache.flink.runtime.taskexecutor.TaskManagerRunner");
      }
      cluster.awaitTaskManagers(taskManagers, Duration.ofMinutes(2));
      return cluster;
    } catch (IOException e) {
      cluster.close();
      throw new UncheckedIOException(e);
    } catch (RuntimeException | Error e) {
      cluster.close();
      throw e;
    }
  }

  /**
   * Starts one process as Flink's scripts start it: the JVM options and the dynamic properties
   * that {@code BashJavaUtils} derives from the configuration's memory settings, then the entry
   * point with the configuration directory.
   */
  private void launch(String name, String resourceParams, String entryPoint) throws IOException {
    List<String> params = bashJavaUtils(resourceParams);
    List<String> command = new ArrayList<>();
    command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
    command.addAll(split(params.get(0)));
    command.addAll(split(System.getProperty("flink.it.jvm.opens", "")));
    Path log = dir.resolve(name + ".log");
    command.add("-Dlog.file=" + log);
    command.add("-Dlog4j.configurationFile=" + dir.resolve("log4j2.properties").toUri());
    command.add("-cp");
    command.add(classPath);
    command.add(Child.class.getName());
    command.add(String.valueOf(ProcessHandle.current().pid()));
    command.add(entryPoint);
    command.add("--configDir");
    command.add(dir.toString());
    command.addAll(split(params.get(1)));
    Process process =
        new ProcessBuilder(command)
            .redirectErrorStream(true)
            .redirectOutput(dir.resolve(name + ".out").toFile())
            .start();
    processes.add(process);
    logs.add(log);
    outs.add(dir.resolve(name + ".out"));
  }

  /**
   * Has each live process collect its garbage and run its finalizers ({@link Child}), and returns
   * once each has, so that what a finalizer logs is in the process's log.
   */
  void collectGarbage(Duration timeout) {
    String token = UUID.randomUUID().toString();
    List<Integer> asked = new ArrayList<>();
    for (int i = 0; i < processes.size(); i++) {
      Process process = processes.get(i);
      if (process.isAlive()) {
        try {
          OutputStream in = process.getOutputStream();
          in.write((Child.GC + " " + token + "\n").getBytes(StandardCharsets.UTF_8));
          in.flush();
          asked.add(i);
        } catch (IOException e) {
          // it exited meanwhile
        }
      }
    }
    String done = Child.GC_DONE + " " + token;
    long deadline = System.nanoTime() + timeout.toNanos();
    for (int i : asked) {
      while (!contains(outs.get(i), done)) {
        if (!processes.get(i).isAlive()) {
          break;
        }
        if (System.nanoTime() > deadline) {
          throw new IllegalStateException(
              String.format("%s did not collect its garbage in %s", outs.get(i), timeout));
        }
        try {
          Thread.sleep(100);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    }
  }

  private static boolean contains(Path file, String text) {
    try {
      return Files.exists(file) && Files.readString(file, StandardCharsets.ISO_8859_1).contains(text);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * The two lines {@code BashJavaUtils} prints for {@code command}: JVM options, then dynamic
   * properties.
   */
  private List<String> bashJavaUtils(String command) throws IOException {
    Process process =
        new ProcessBuilder(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                classPath,
                "org.apache.flink.runtime.util.bash.BashJavaUtils",
                command,
                "--configDir",
                dir.toString())
            .redirectErrorStream(true)
            .start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    List<String> results = new ArrayList<>();
    for (String line : output.split("\n")) {
      if (line.startsWith(RESULT)) {
        results.add(line.substring(RESULT.length()).trim());
      }
    }
    if (results.size() < 2) {
      throw new IllegalStateException("BashJavaUtils " + command + " printed:\n" + output);
    }
    return results.subList(results.size() - 2, results.size());
  }

  private void awaitTaskManagers(int count, Duration timeout) {
    HttpClient http = HttpClient.newHttpClient();
    long deadline = System.nanoTime() + timeout.toNanos();
    Pattern registered = Pattern.compile("\"taskmanagers\"\\s*:\\s*(\\d+)");
    while (System.nanoTime() < deadline) {
      for (int i = 0; i < processes.size(); i++) {
        if (!processes.get(i).isAlive()) {
          throw new IllegalStateException(
              String.format(
                  "a Flink process exited (%d); see %s and its .out",
                  processes.get(i).exitValue(), logs.get(i)));
        }
      }
      try {
        HttpResponse<String> overview =
            http.send(
                HttpRequest.newBuilder(rest.resolve("/overview"))
                    .timeout(Duration.ofSeconds(5))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        Matcher m = registered.matcher(overview.body());
        if (overview.statusCode() == 200 && m.find() && Integer.parseInt(m.group(1)) >= count) {
          return;
        }
      } catch (IOException e) {
        // not serving yet
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      try {
        Thread.sleep(250);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    throw new IllegalStateException(
        String.format(
            "the Flink cluster did not register %d TaskManagers in %s; see %s",
            count, timeout, dir));
  }

  @Override
  public void close() {
    processes.forEach(Process::destroy);
    for (Process process : processes) {
      try {
        if (!process.waitFor(20, TimeUnit.SECONDS)) {
          process.destroyForcibly();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        process.destroyForcibly();
      }
    }
  }

  /**
   * A cluster process's main: Flink's entry point, in a JVM that halts once the test JVM that
   * started it is gone, so that a test JVM killed by a timeout leaves no cluster behind. On a line
   * {@code gc <token>} on its standard input, it collects its garbage, runs its finalizers, and
   * prints {@code flink-it-gc-done <token>} ({@link #collectGarbage}).
   */
  public static final class Child {
    static final String GC = "gc";
    static final String GC_DONE = "flink-it-gc-done";

    private Child() {}

    public static void main(String[] args) throws Throwable {
      long parent = Long.parseLong(args[0]);
      Thread watch =
          new Thread(
              () -> {
                while (ProcessHandle.of(parent).map(ProcessHandle::isAlive).orElse(false)) {
                  try {
                    Thread.sleep(1000);
                  } catch (InterruptedException e) {
                    return;
                  }
                }
                Runtime.getRuntime().halt(143);
              },
              "flink-it-parent-watch");
      watch.setDaemon(true);
      watch.start();
      Thread gc = new Thread(Child::collectOnRequest, "flink-it-gc");
      gc.setDaemon(true);
      gc.start();
      Class.forName(args[1])
          .getMethod("main", String[].class)
          .invoke(null, (Object) Arrays.copyOfRange(args, 2, args.length));
    }

    @SuppressWarnings("removal")
    private static void collectOnRequest() {
      try (BufferedReader in =
          new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
        for (String line = in.readLine(); line != null; line = in.readLine()) {
          if (line.startsWith(GC + " ")) {
            System.gc();
            System.runFinalization();
            System.out.println(GC_DONE + " " + line.substring(GC.length() + 1));
            System.out.flush();
          }
        }
      } catch (IOException e) {
        // the test JVM is gone, and the watch halts this one
      }
    }
  }

  private static List<String> split(String options) {
    return options.isBlank() ? List.of() : Arrays.asList(options.trim().split("\\s+"));
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
