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

import java.io.IOException;
import java.io.Writer;
import java.util.AbstractMap;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import org.intentlog.CommittedSet;
import org.intentlog.LogView;
import org.intentlog.Replay;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;

/**
 * What replaying each kind of record costs: the time replay spends on a record, by the record's
 * kind, in four stages, each timed on its own: decode (the envelope, the intention and a delta's
 * payload), witness (each table action's conflict witness, extracted on the state where the
 * record lands), check ({@code verify}: the record's well-formedness and each action's checks,
 * the witness again among them) and apply. Each pass replays the window (the last {@code window}
 * records of the log, or all of them) onto one builder from the state before it, as a replay of
 * a batch does, so a stage's times are replay's own, the copies a builder makes on its first
 * change to a map's bucket included. A record's time in a stage is its median over the measured
 * passes; a kind's is the median and mean of its records'.
 *
 * <p>A record's kind is its action's (one action) or its transaction's (several): an inline
 * table's update by the updates its delta carries (a snapshot by its operation, then the other
 * updates by name), or as full metadata; a pointer table's update; any other action by its name.
 * On an oracle trace (the log generator's {@code oracle}: every record applies) this is the cost
 * of each kind when its witnesses validate. A rejected record (a captured log's conflict) is
 * timed through its check and counted apart.
 *
 * <p>With {@code buckets} {@code owned}, each pass's builder first puts every entry of each of its
 * maps back as it is, untimed, so that it owns every bucket and no record's change copies one:
 * against the default, {@code shared}, what the copies cost the records that make them. Each pass
 * also counts the buckets its builder owns at its end (in {@code shared}, those its records copied
 * or made).
 *
 * <p>Run with the test classpath, after {@code mvn test-compile}:
 *
 * <pre>{@code
 * java -Xmx4g -cp <test classpath> org.apache.iceberg.io.RecordCostProfile <log.bin> \
 *     [passes 20] [window 0: all] [out.jsonl, - for none] [buckets shared|owned]
 * }</pre>
 */
public final class RecordCostProfile {
  private static final String[] STAGES = {"decode", "witness", "check", "apply"};
  private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
      new com.fasterxml.jackson.databind.ObjectMapper();

  private RecordCostProfile() {}

  public static void main(String[] args) throws IOException {
    Path log = Path.of(args[0]);
    int passes = args.length > 1 ? Integer.parseInt(args[1]) : 20;
    int window = args.length > 2 ? Integer.parseInt(args[2]) : 0;
    Path out = args.length > 3 && !args[3].equals("-") ? Path.of(args[3]) : null;
    String buckets = args.length > 4 ? args[4] : "shared";
    if (!buckets.equals("shared") && !buckets.equals("owned")) {
      throw new IllegalArgumentException("buckets is shared or owned, not " + buckets);
    }

    LogView view = AtomicFileLog.decode(Files.readAllBytes(log));
    byte[] checkpoint = view.checkpoint().orElseThrow();
    List<byte[]> all = view.records();
    CatalogStateMachine machine = CatalogStateMachine.INSTANCE;
    LogEnvelope.Checkpoint envelope = LogEnvelope.decodeCheckpoint(checkpoint);
    int at = window > 0 ? Math.max(0, all.size() - window) : 0;
    Replay.Result<CatalogState.Builder> before =
        Replay.replayOnto(machine, machine.decodeCheckpoint(envelope.state()),
            CommittedSet.of(envelope.committed()).toBuilder(), envelope.logId(), 0,
            all.subList(0, at), null);
    CatalogState start = before.builder().build();
    List<byte[]> records = new ArrayList<>(all.subList(at, all.size()));
    int n = records.size();

    String[] kinds = new String[n];
    for (int i = 0; i < n; i++) {
      LogEnvelope.Record record = LogEnvelope.decodeRecord(records.get(i));
      kinds[i] = record.isIntention() ? kind(machine.decodeIntention(record.intention())) : null;
    }

    // [stage][record][pass], nanoseconds
    long[][][] times = new long[STAGES.length][n][passes];
    boolean[] applied = new boolean[n];
    int warmup = Math.max(3, passes / 2);
    int tables = 0;
    long ownedBuckets = 0;
    for (int pass = -warmup; pass < passes; pass++) {
      CatalogState.Builder builder = machine.toBuilder(start);
      if (buckets.equals("owned")) {
        sharedMaps(builder).forEach(RecordCostProfile::ownEveryBucket);
      }
      for (int i = 0; i < n; i++) {
        if (kinds[i] == null) {
          continue; // a GC or PageOut record changes only the committed set
        }
        long t0 = System.nanoTime();
        LogEnvelope.Record record = LogEnvelope.decodeRecord(records.get(i));
        ProtoCodec.CatalogIntention intention = machine.decodeIntention(record.intention());
        for (ProtoCodec.Action action : intention.actions()) {
          if (action instanceof ProtoCodec.UpdateTableInlineAction) {
            ProtoCodec.UpdateTableInlineAction update = (ProtoCodec.UpdateTableInlineAction) action;
            if (update.deltaBytes != null) {
              update.table().delta(); // decoded once, for the check and the apply
            }
          }
        }
        long t1 = System.nanoTime();
        for (ProtoCodec.Action action : intention.actions()) {
          TableAction table = tableAction(action);
          if (table != null) {
            ReplayView landing = ReplayView.of(builder, table.tableId());
            if (landing.exists()) {
              builder.conflictEncoding().witness(table, landing);
            }
          }
        }
        long t2 = System.nanoTime();
        boolean applies = intention.verify(builder);
        long t3 = System.nanoTime();
        if (applies) {
          intention.apply(builder);
        }
        long t4 = System.nanoTime();
        if (pass >= 0) {
          times[0][i][pass] = t1 - t0;
          times[1][i][pass] = t2 - t1;
          times[2][i][pass] = t3 - t2;
          times[3][i][pass] = t4 - t3;
          applied[i] = applies;
        }
      }
      ownedBuckets = sharedMaps(builder).stream().mapToLong(RecordCostProfile::ownedBuckets).sum();
      tables = builder.build().tables().size();
    }

    // A record's median per stage; then by kind
    Map<String, List<double[]>> byKind = new TreeMap<>();
    int rejected = 0;
    int other = 0;
    for (int i = 0; i < n; i++) {
      if (kinds[i] == null) {
        other++;
        continue;
      }
      double[] medians = new double[STAGES.length];
      for (int s = 0; s < STAGES.length; s++) {
        long[] t = times[s][i].clone();
        Arrays.sort(t);
        medians[s] = t[passes / 2] / 1e3;
      }
      String kind = applied[i] ? kinds[i] : "(rejected) " + kinds[i];
      rejected += applied[i] ? 0 : 1;
      byKind.computeIfAbsent(kind, k -> new ArrayList<>()).add(medians);
    }

    double total = 0;
    for (List<double[]> rows : byKind.values()) {
      for (double[] row : rows) {
        total += Arrays.stream(row).sum();
      }
    }
    System.out.printf(Locale.ROOT,
        "%s: %d records (%d timed, %d rejected, %d GC or PageOut) after %d, %d tables at the end; %d passes"
            + " of the window, %.0f records/s replayed; buckets %s, %d owned at a pass's end%n",
        log, n, n - other, rejected, other, at, tables, passes,
        (n - other) / (total / 1e6), buckets, ownedBuckets);
    System.out.printf(Locale.ROOT, "%-64s %6s %6s | %s | %s%n", "kind", "n", "share",
        "median us: decode witness check apply", "mean us: decode witness check apply");
    List<Map.Entry<String, List<double[]>>> ordered = new ArrayList<>(byKind.entrySet());
    ordered.sort((a, b) -> Double.compare(sum(b.getValue()), sum(a.getValue())));
    try (Writer json = out != null ? Files.newBufferedWriter(out, StandardCharsets.UTF_8) : null) {
      for (Map.Entry<String, List<double[]>> entry : ordered) {
        List<double[]> rows = entry.getValue();
        double[] median = new double[STAGES.length];
        double[] mean = new double[STAGES.length];
        for (int s = 0; s < STAGES.length; s++) {
          double[] column = new double[rows.size()];
          for (int r = 0; r < rows.size(); r++) {
            column[r] = rows.get(r)[s];
          }
          Arrays.sort(column);
          median[s] = column[column.length / 2];
          mean[s] = Arrays.stream(column).average().orElse(0);
        }
        System.out.printf(Locale.ROOT, "%-64s %6d %5.1f%% | %7.1f %7.1f %7.1f %7.1f | %7.1f %7.1f"
                + " %7.1f %7.1f%n",
            abbreviate(entry.getKey(), 64), rows.size(), 100 * sum(rows) / total,
            median[0], median[1], median[2], median[3], mean[0], mean[1], mean[2], mean[3]);
        if (json != null) {
          Map<String, Object> row = new LinkedHashMap<>();
          row.put("log", log.toString());
          row.put("tables", tables);
          row.put("buckets", buckets);
          row.put("owned_buckets", ownedBuckets);
          row.put("kind", entry.getKey());
          row.put("records", rows.size());
          row.put("share", sum(rows) / total);
          for (int s = 0; s < STAGES.length; s++) {
            row.put(STAGES[s] + "_median_us", median[s]);
            row.put(STAGES[s] + "_mean_us", mean[s]);
          }
          json.write(JSON.writeValueAsString(row));
          json.write('\n');
        }
      }
    }
  }

  /** The builder's maps that share buckets with the state it continues (its SharedMap fields). */
  private static List<SharedMap<?, ?>> sharedMaps(CatalogState.Builder builder) {
    List<SharedMap<?, ?>> maps = new ArrayList<>();
    for (Field field : CatalogState.Builder.class.getDeclaredFields()) {
      if (SharedMap.class.isAssignableFrom(field.getType())) {
        field.setAccessible(true);
        try {
          maps.add((SharedMap<?, ?>) field.get(builder));
        } catch (IllegalAccessException e) {
          throw new IllegalStateException(e);
        }
      }
    }
    return maps;
  }

  /** Puts each entry back as it is: the map copies every bucket it shares, and changes none. */
  private static <K, V> void ownEveryBucket(SharedMap<K, V> map) {
    List<Map.Entry<K, V>> entries = new ArrayList<>(map.size());
    map.forEach((key, value) -> entries.add(new AbstractMap.SimpleImmutableEntry<>(key, value)));
    for (Map.Entry<K, V> entry : entries) {
      map.put(entry.getKey(), entry.getValue());
    }
  }

  /** The buckets a map owns: those its builder copied or made since it shared them. */
  private static long ownedBuckets(SharedMap<?, ?> map) {
    try {
      Field field = SharedMap.class.getDeclaredField("ownsBucket");
      field.setAccessible(true);
      return Arrays.stream((long[]) field.get(map)).map(Long::bitCount).sum();
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static double sum(List<double[]> rows) {
    double sum = 0;
    for (double[] row : rows) {
      sum += Arrays.stream(row).sum();
    }
    return sum;
  }

  private static String abbreviate(String text, int width) {
    return text.length() <= width ? text : text.substring(0, width - 1) + "~";
  }

  /** A record's kind: its action's, or its transaction's actions' with their counts. */
  static String kind(ProtoCodec.CatalogIntention intention) {
    List<ProtoCodec.Action> actions = intention.actions();
    if (actions.size() == 1) {
      return kind(actions.get(0));
    }
    Map<String, Integer> counts = new TreeMap<>();
    for (ProtoCodec.Action action : actions) {
      counts.merge(kind(action), 1, Integer::sum);
    }
    StringBuilder text = new StringBuilder("txn:");
    counts.forEach((kind, count) -> text.append(' ').append(count).append("x ").append(kind)
        .append(';'));
    return text.substring(0, text.length() - 1);
  }

  static String kind(ProtoCodec.Action action) {
    if (action instanceof ProtoCodec.UpdateTableInlineAction) {
      ProtoCodec.UpdateTableInlineAction update = (ProtoCodec.UpdateTableInlineAction) action;
      if (update.deltaBytes == null) {
        return update.headOnly ? "inline full (head only)" : "inline full";
      }
      SortedSet<String> snapshots = new TreeSet<>();
      SortedSet<String> others = new TreeSet<>();
      for (InlineDeltaCodec.DeltaUpdate change : update.table().delta().updates) {
        if (change instanceof InlineDeltaCodec.AddSnapshotUpdate) {
          Map<String, String> summary = ((InlineDeltaCodec.AddSnapshotUpdate) change).summary;
          snapshots.add(summary != null ? summary.getOrDefault("operation", "?") : "?");
        } else {
          others.add(change.getClass().getSimpleName().replace("Update", ""));
        }
      }
      String head = snapshots.isEmpty() ? "inline delta" : "inline " + String.join("+", snapshots);
      return others.isEmpty() ? head : head + " [" + String.join(",", others) + "]";
    }
    if (action instanceof ProtoCodec.UpdateTableLocationAction) {
      return "pointer update";
    }
    return action.getClass().getSimpleName().replace("Action", "");
  }

  /** The action as a conflict encoding sees it, if it is a table action the encoding judges. */
  private static TableAction tableAction(ProtoCodec.Action action) {
    if (action instanceof ProtoCodec.UpdateTableInlineAction) {
      return ((ProtoCodec.UpdateTableInlineAction) action).table();
    } else if (action instanceof ProtoCodec.UpdateTableLocationAction) {
      return ((ProtoCodec.UpdateTableLocationAction) action).table();
    } else if (action instanceof ProtoCodec.ReadTableAction) {
      return ((ProtoCodec.ReadTableAction) action).table();
    }
    return null;
  }
}
