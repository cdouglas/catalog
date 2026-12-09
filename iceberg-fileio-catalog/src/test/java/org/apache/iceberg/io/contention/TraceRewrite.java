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
package org.apache.iceberg.io.contention;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.ContentionAccess;
import org.apache.iceberg.io.FileIOCatalog;
import org.apache.iceberg.io.InMemoryAtomicFileIO;
import org.apache.iceberg.io.PositionOutputStream;
import org.intentlog.Replay;
import org.intentlog.fileio.AtomicFileLog;
import org.intentlog.wire.LogEnvelope;

/**
 * Rewrites of a generated trace ({@link LogTrace}), named by its configuration's {@code rewrite}:
 *
 * <p>{@code strip-expiries}: the trace without its expiries, as its writer would have written it
 * had it expired nothing. It holds for a single writer's oracle trace (generator single), every
 * record of which was staged on the state the records before it reached: a record after an
 * expiry names only what the table had then (its parent and branch heads, pooled manifests, its
 * base's sequence number and row id), all of which the table also has without the expiry, whose
 * removals no later record reads. So the rewrite drops each record that only removes snapshots
 * (an {@code UpdateTableInline} whose delta holds {@code RemoveSnapshots} updates and nothing but
 * statistics' removals), and renumbers every later update of that table, whose version (the one
 * its writer read) is one lower per expiry dropped before it: each expiry made one version. What
 * replay derives (versions, the metadata log's inline locations, the conflict encoding's stamps,
 * the snapshot log, the manifest pool) it derives anew. It refuses, rather than renumber, a
 * record past a dropped expiry that it cannot renumber exactly: an action other than an inline
 * table's update (a drop, a rename, a location change, a read pin), a table's metadata in full
 * (its head carries the logs as they were with the expiries), snapshots brought back from pages,
 * and any update whose version does not follow its table's last (the trace is not one writer's).
 *
 * <p>{@link #verify} replays the source and the rewrite through catalogs of their own and checks
 * that every table holds, in the rewrite, the source's snapshots, as they are there, and the
 * snapshots its expiries removed, with the same refs, schemas, specs, properties and numbering,
 * at its version less the expiries dropped.
 */
final class TraceRewrite {
  static final String STRIP_EXPIRIES = "strip-expiries";

  // catalog.proto: Intention.actions; Action's oneof; UpdateTableInline's fields; a delta's
  // updates and the updates that remove (snapshots, statistics, partition statistics)
  private static final int INTENTION_ACTIONS = 3;
  private static final int ACTION_UPDATE_TABLE_INLINE = 9;
  private static final int UTI_ID = 1;
  private static final int UTI_VERSION = 2;
  private static final int UTI_DELTA = 3;
  private static final int DELTA_UPDATES = 1;
  private static final int UPDATE_REMOVE_SNAPSHOTS = 3;
  private static final Set<Integer> UPDATE_REMOVALS = Set.of(3, 17, 19);
  private static final int REMOVE_SNAPSHOTS_IDS = 1;

  private TraceRewrite() {}

  /**
   * Compares two traces record for record by {@link #shape}, and both with the first's rewrite:
   *
   * <pre>{@code
   * TraceRewrite compare <trace dir> <trace dir> <out.json>
   * }</pre>
   *
   * writes how many records each holds, how many the first holds once stripped of its expiries,
   * and how many of the stripped first's records have the second's shape, with the first few
   * that do not.
   */
  public static void main(String[] args) throws Exception {
    if (args.length != 4 || !args[0].equals("compare")) {
      throw new IllegalArgumentException("TraceRewrite compare <trace dir> <trace dir> <out.json>");
    }
    List<byte[]> a = AtomicFileLog.decode(Files.readAllBytes(Path.of(args[1], "log.bin")))
        .records();
    List<byte[]> b = AtomicFileLog.decode(Files.readAllBytes(Path.of(args[2], "log.bin")))
        .records();
    Stripped stripped = stripExpiries(a);
    List<byte[]> s = stripped.records();
    int same = 0;
    List<String> differ = new ArrayList<>();
    for (int i = 0; i < Math.min(s.size(), b.size()); i++) {
      String x = shape(s.get(i));
      String y = shape(b.get(i));
      if (x.equals(y)) {
        same++;
      } else if (differ.size() < 10) {
        differ.add(i + ": " + x + " / " + y);
      }
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("a", args[1]);
    out.put("b", args[2]);
    out.put("a_records", a.size());
    out.put("b_records", b.size());
    out.putAll(stripped.summary());
    out.put("compared", Math.min(s.size(), b.size()));
    out.put("same_shape", same);
    out.put("first_differences", differ);
    BenchConfig.MAPPER.writerWithDefaultPrettyPrinter().writeValue(Path.of(args[3]).toFile(), out);
    System.out.println(BenchConfig.MAPPER.writeValueAsString(out));
  }

  /** A trace's records without its expiries, and what the rewrite dropped. */
  record Stripped(List<byte[]> records, int expiries, Set<Long> removedSnapshots,
      Map<Integer, Integer> expiriesByTable, int renumbered) {
    Map<String, Object> summary() {
      Map<String, Object> summary = new LinkedHashMap<>();
      summary.put("rewrite", STRIP_EXPIRIES);
      summary.put("entries", records.size());
      summary.put("entry_bytes", records.stream().mapToLong(r -> r.length).sum());
      summary.put("stripped", expiries);
      summary.put("stripped_snapshots", removedSnapshots.size());
      summary.put("renumbered", renumbered);
      summary.put("stripped_by_table", new TreeMap<>(expiriesByTable));
      return summary;
    }
  }

  /** {@code records} (a trace's entries) without their expiries: see the class's description. */
  static Stripped stripExpiries(List<byte[]> records) {
    List<byte[]> out = new ArrayList<>(records.size());
    Map<Integer, Integer> dropped = new HashMap<>();
    Map<Integer, Integer> lastSource = new HashMap<>();
    Map<Integer, Integer> lastOut = new HashMap<>();
    Set<Long> removed = new HashSet<>();
    int expiries = 0;
    int renumbered = 0;
    for (int i = 0; i < records.size(); i++) {
      byte[] bytes = records.get(i);
      LogEnvelope.Record record = LogEnvelope.decodeRecord(bytes);
      if (!record.isIntention()) {
        throw new IllegalArgumentException("entry " + i + " is not an intention: a generated trace"
            + " holds intentions alone");
      }
      List<Field> actions = new ArrayList<>();
      for (Field field : Field.parse(record.intention())) {
        if (field.number != INTENTION_ACTIONS || field.wireType != 2) {
          throw new IllegalArgumentException("entry " + i + ": an intention field " + field.number);
        }
        actions.add(field);
      }
      List<Update> updates = new ArrayList<>();
      boolean others = false;
      for (Field action : actions) {
        List<Field> oneof = Field.parse(action.value);
        if (oneof.size() == 1 && oneof.get(0).number == ACTION_UPDATE_TABLE_INLINE) {
          updates.add(Update.parse(oneof.get(0).value));
        } else {
          others = true;
        }
      }
      for (Update update : updates) {
        Integer last = lastSource.put(update.id, update.version);
        if (last != null && update.version != last + 1) {
          throw new IllegalArgumentException(String.format("entry %d: table %d's update at version"
              + " %d follows one at %d: not a single writer's trace, every record applied where it"
              + " landed", i, update.id, update.version, last));
        }
      }

      if (!others && updates.size() == 1 && updates.get(0).expiry()) {
        Update expiry = updates.get(0);
        dropped.merge(expiry.id, 1, Integer::sum);
        removed.addAll(expiry.removedSnapshots());
        expiries++;
        continue;
      }
      boolean shifts = updates.stream().anyMatch(u -> dropped.getOrDefault(u.id, 0) > 0);
      if (!dropped.isEmpty() && others) {
        throw new IllegalArgumentException("entry " + i + " holds an action other than an inline"
            + " table's update, past a dropped expiry: the rewrite renumbers inline updates alone");
      }
      byte[] rewritten = bytes;
      if (shifts) {
        ByteArrayOutputStream intention = new ByteArrayOutputStream();
        for (Field action : actions) {
          Update update = Update.parse(Field.parse(action.value).get(0).value);
          int shift = dropped.getOrDefault(update.id, 0);
          byte[] body = shift > 0 ? update.renumbered(update.version - shift, i) : update.bytes;
          Field.write(intention, INTENTION_ACTIONS, Field.bytes(ACTION_UPDATE_TABLE_INLINE, body));
        }
        rewritten = LogEnvelope.encodeRecord(record.id(), intention.toByteArray());
        renumbered++;
      }
      for (Update update : updates) {
        int version = update.version - dropped.getOrDefault(update.id, 0);
        Integer last = lastOut.put(update.id, version);
        if (last != null && version != last + 1) {
          throw new IllegalStateException("entry " + i + ": renumbered to " + version + " after "
              + last);
        }
      }
      out.add(rewritten);
    }
    return new Stripped(out, expiries, removed, dropped, renumbered);
  }

  /**
   * Writes the rewrite of the trace in {@code source} (its log.bin) that {@code rewrite} names to
   * {@code dir}'s log.bin, verified ({@link #verify}); returns its summary.
   */
  static Map<String, Object> rewrite(String rewrite, Path source, Path dir) throws IOException {
    if (!rewrite.equals(STRIP_EXPIRIES)) {
      throw new IllegalArgumentException("rewrite is " + STRIP_EXPIRIES + ", not " + rewrite);
    }
    long started = System.nanoTime();
    var log = AtomicFileLog.decode(Files.readAllBytes(source.resolve("log.bin")));
    byte[] checkpoint = log.checkpoint().orElseThrow();
    Stripped stripped = stripExpiries(log.records());
    long rewritten = System.nanoTime();
    Map<String, Object> summary = stripped.summary();
    summary.put("source_entries", log.records().size());
    summary.putAll(verify(checkpoint, log.records(), stripped));
    Files.createDirectories(dir);
    Files.write(dir.resolve("log.bin"), AtomicFileLog.encode(0L, checkpoint, stripped.records()));
    summary.put("rewrite_s", (rewritten - started) / 1e9);
    summary.put("verify_s", (System.nanoTime() - rewritten) / 1e9);
    return summary;
  }

  /**
   * Checks the rewrite against its source: a replay of the rewrite rejects nothing, and each table
   * of the source holds, in the rewrite, the source's snapshots as they are there and the
   * snapshots the dropped expiries removed (no other), the same refs, schemas, specs, sort orders,
   * properties, last sequence number, next row id and location, at its version less the expiries
   * dropped. Throws IllegalStateException naming the first difference; returns the counts it
   * checked.
   */
  static Map<String, Object> verify(byte[] checkpoint, List<byte[]> source, Stripped stripped) {
    Map<String, Long> rejections = new TreeMap<>();
    Replay.replay(ContentionAccess.machine(), checkpoint, stripped.records(), null,
        (id, why) -> rejections.merge(why != null ? why : "unexplained", 1L, Long::sum));
    if (!rejections.isEmpty()) {
      throw new IllegalStateException("the rewrite's replay rejects entries: " + rejections);
    }
    Map<String, Object> checked = new LinkedHashMap<>();
    try (Loaded before = new Loaded(checkpoint, source);
        Loaded after = new Loaded(checkpoint, stripped.records())) {
      List<TableIdentifier> tables = before.catalog.listTables(Namespace.of("ns"));
      if (!new HashSet<>(tables).equals(new HashSet<>(after.catalog.listTables(Namespace.of("ns"))))) {
        throw new IllegalStateException("the rewrite holds other tables");
      }
      Set<Long> extra = new HashSet<>();
      long snapshots = 0;
      long manifests = 0;
      for (TableIdentifier name : tables) {
        Table x = before.catalog.loadTable(name);
        Table s = after.catalog.loadTable(name);
        TableMetadata mx = ((HasTableOperations) x).operations().current();
        TableMetadata ms = ((HasTableOperations) s).operations().current();
        Map<Long, Snapshot> kept = new HashMap<>();
        ms.snapshots().forEach(snapshot -> kept.put(snapshot.snapshotId(), snapshot));
        for (Snapshot snapshot : mx.snapshots()) {
          Snapshot same = kept.remove(snapshot.snapshotId());
          if (same == null) {
            throw new IllegalStateException(name + ": the rewrite lacks snapshot "
                + snapshot.snapshotId());
          }
          require(name, "snapshot " + snapshot.snapshotId(), describe(snapshot), describe(same));
          List<String> paths = paths(snapshot.allManifests(x.io()));
          require(name, "snapshot " + snapshot.snapshotId() + "'s manifests", paths,
              paths(same.allManifests(s.io())));
          snapshots++;
          manifests += paths.size();
        }
        extra.addAll(kept.keySet());
        require(name, "refs", mx.refs(), ms.refs());
        require(name, "current snapshot", mx.currentSnapshot() == null ? null
            : mx.currentSnapshot().snapshotId(), ms.currentSnapshot() == null ? null
            : ms.currentSnapshot().snapshotId());
        require(name, "last sequence number", mx.lastSequenceNumber(), ms.lastSequenceNumber());
        require(name, "next row id", mx.nextRowId(), ms.nextRowId());
        require(name, "schemas", mx.schemas().toString(), ms.schemas().toString());
        require(name, "current schema", mx.currentSchemaId(), ms.currentSchemaId());
        require(name, "specs", mx.specs().toString(), ms.specs().toString());
        require(name, "sort orders", mx.sortOrders().toString(), ms.sortOrders().toString());
        require(name, "properties", mx.properties(), ms.properties());
        require(name, "location", mx.location(), ms.location());
        require(name, "format version", mx.formatVersion(), ms.formatVersion());
        require(name, "statistics", mx.statisticsFiles().size(), ms.statisticsFiles().size());
        int shift = stripped.expiriesByTable().getOrDefault(tableId(mx.metadataFileLocation()), 0);
        require(name, "version less the expiries dropped",
            version(mx.metadataFileLocation()) - shift, version(ms.metadataFileLocation()));
        if (ms.snapshotLog().size() < mx.snapshotLog().size()) {
          throw new IllegalStateException(name + ": the rewrite's snapshot log is shorter");
        }
      }
      if (!extra.equals(stripped.removedSnapshots())) {
        throw new IllegalStateException("the rewrite's snapshots beyond the source's are not the"
            + " ones the expiries removed: " + extra.size() + " against "
            + stripped.removedSnapshots().size());
      }
      checked.put("verified", true);
      checked.put("verified_tables", tables.size());
      checked.put("verified_snapshots", snapshots);
      checked.put("verified_manifests", manifests);
    }
    return checked;
  }

  // A delta's fields whose values the system clock or Iceberg's random ids set: last_updated_ms;
  // in an AddSnapshot, its id, timestamp and parent's id; elsewhere a snapshot's id, a manifest
  // entry (its path names a random UUID, its length the data files' paths) and a path's suffix
  private static final int DELTA_LAST_UPDATED_MS = 2;
  private static final Map<Integer, Set<Integer>> VARYING = Map.of(
      1, Set.of(1, 4, 7), 2, Set.of(2), 12, Set.of(1, 2), 13, Set.of(1, 2));

  /**
   * A record's structure and the values no clock or random id sets, to compare two generations'
   * records: its actions; an inline update's table id, version and fields; its delta's fields
   * (base sequence number, row id, the manifest prefix's digest by value) and each update's kind
   * and fields, by value but where the clock or Iceberg's random ids set them (by number then).
   */
  static String shape(byte[] bytes) {
    StringBuilder out = new StringBuilder();
    for (Field action : Field.parse(LogEnvelope.decodeRecord(bytes).intention())) {
      for (Field oneof : Field.parse(action.value)) {
        out.append('A').append(oneof.number);
        if (oneof.number != ACTION_UPDATE_TABLE_INLINE) {
          out.append(';');
          continue;
        }
        for (Field field : Field.parse(oneof.value)) {
          if (field.number == UTI_DELTA) {
            out.append(" delta[");
            for (Field d : Field.parse(field.value)) {
              if (d.number == DELTA_UPDATES) {
                Field update = Field.parse(d.value).get(0);
                out.append(" u").append(update.number).append('(');
                Set<Integer> varying = VARYING.getOrDefault(update.number, Set.of());
                for (Field f : Field.parse(update.value)) {
                  out.append(f.number);
                  if (!varying.contains(f.number)) {
                    out.append('=').append(f.wireType == 0 ? Long.toString(f.varint)
                        : java.util.HexFormat.of().formatHex(f.raw));
                  }
                  out.append(',');
                }
                out.append(')');
              } else if (d.number == DELTA_LAST_UPDATED_MS) {
                out.append(' ').append(d.number);
              } else {
                out.append(' ').append(java.util.HexFormat.of().formatHex(d.raw));
              }
            }
            out.append(']');
          } else {
            out.append(' ').append(field.number).append('=')
                .append(field.wireType == 0 ? Long.toString(field.varint) : "len");
          }
        }
        out.append(';');
      }
    }
    return out.toString();
  }

  private static void require(TableIdentifier table, String what, Object source, Object rewrite) {
    if (!Objects.equals(source, rewrite)) {
      throw new IllegalStateException(table + ": " + what + " differs: " + source + " in the"
          + " source, " + rewrite + " in the rewrite");
    }
  }

  private static String describe(Snapshot snapshot) {
    return String.join("|", String.valueOf(snapshot.sequenceNumber()),
        String.valueOf(snapshot.parentId()), String.valueOf(snapshot.timestampMillis()),
        String.valueOf(snapshot.operation()), String.valueOf(new TreeMap<>(snapshot.summary())),
        String.valueOf(snapshot.schemaId()), String.valueOf(snapshot.firstRowId()),
        String.valueOf(snapshot.addedRows()));
  }

  private static List<String> paths(List<ManifestFile> manifests) {
    List<String> paths = new ArrayList<>(manifests.size());
    for (ManifestFile manifest : manifests) {
      paths.add(manifest.path() + "#" + manifest.sequenceNumber() + "/" + manifest.length() + "/"
          + manifest.addedFilesCount() + "/" + manifest.existingFilesCount() + "/"
          + manifest.deletedFilesCount());
    }
    return paths;
  }

  // An inline table's metadata location, inline://<table>#<id>.<version>: its id and version
  private static int tableId(String location) {
    String tail = location.substring(location.lastIndexOf('#') + 1);
    return Integer.parseInt(tail.substring(0, tail.indexOf('.')));
  }

  private static int version(String location) {
    return Integer.parseInt(location.substring(location.lastIndexOf('.') + 1));
  }

  /** A catalog over a trace's checkpoint and entries, in a store of its own. */
  private static final class Loaded implements AutoCloseable {
    private static final String LOCATION = "mem:///warehouse/catalog";
    private final InMemoryAtomicFileIO io = new InMemoryAtomicFileIO();
    private final FileIOCatalog catalog;

    Loaded(byte[] checkpoint, List<byte[]> records) {
      io.recordHistory(false);
      try (PositionOutputStream out = io.newOutputFile(LOCATION).create()) {
        out.write(AtomicFileLog.encode(0L, checkpoint, records));
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      this.catalog = new FileIOCatalog("trace", LOCATION, io, new HashMap<>());
      catalog.initialize("trace", new HashMap<>());
    }

    @Override
    public void close() {
      try {
        catalog.close();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  /** One field of a protobuf message: its number, wire type, value (varint or bytes), raw bytes. */
  private static final class Field {
    final int number;
    final int wireType;
    final long varint;
    final byte[] value;
    final byte[] raw;

    private Field(int number, int wireType, long varint, byte[] value, byte[] raw) {
      this.number = number;
      this.wireType = wireType;
      this.varint = varint;
      this.value = value;
      this.raw = raw;
    }

    static List<Field> parse(byte[] message) {
      List<Field> fields = new ArrayList<>();
      int[] at = {0};
      while (at[0] < message.length) {
        int start = at[0];
        long tag = varint(message, at);
        int number = (int) (tag >>> 3);
        int wireType = (int) (tag & 7);
        long varint = 0;
        byte[] value = null;
        switch (wireType) {
          case 0:
            varint = varint(message, at);
            break;
          case 1:
            at[0] += 8;
            break;
          case 2:
            int length = (int) varint(message, at);
            value = java.util.Arrays.copyOfRange(message, at[0], at[0] + length);
            at[0] += length;
            break;
          case 5:
            at[0] += 4;
            break;
          default:
            throw new IllegalArgumentException("wire type " + wireType);
        }
        if (at[0] > message.length) {
          throw new IllegalArgumentException("truncated field " + number);
        }
        fields.add(new Field(number, wireType, varint, value,
            java.util.Arrays.copyOfRange(message, start, at[0])));
      }
      return fields;
    }

    private static long varint(byte[] bytes, int[] at) {
      long value = 0;
      for (int shift = 0; shift < 64; shift += 7) {
        byte b = bytes[at[0]++];
        value |= (long) (b & 0x7F) << shift;
        if ((b & 0x80) == 0) {
          return value;
        }
      }
      throw new IllegalArgumentException("varint too long");
    }

    static void writeVarint(OutputStream out, long value) {
      try {
        while ((value & ~0x7FL) != 0) {
          out.write((int) ((value & 0x7F) | 0x80));
          value >>>= 7;
        }
        out.write((int) value);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    static byte[] bytes(int number, byte[] value) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      write(out, number, value);
      return out.toByteArray();
    }

    static void write(ByteArrayOutputStream out, int number, byte[] value) {
      writeVarint(out, ((long) number << 3) | 2);
      writeVarint(out, value.length);
      out.writeBytes(value);
    }
  }

  /** An inline table's update (catalog.proto UpdateTableInline): its id, version, delta's kinds. */
  private static final class Update {
    final byte[] bytes;
    final List<Field> fields;
    final int id;
    final int version;

    private Update(byte[] bytes, List<Field> fields, int id, int version) {
      this.bytes = bytes;
      this.fields = fields;
      this.id = id;
      this.version = version;
    }

    static Update parse(byte[] bytes) {
      List<Field> fields = Field.parse(bytes);
      int id = -1;
      int version = -1;
      for (Field field : fields) {
        if (field.number == UTI_ID) {
          id = (int) field.varint;
        } else if (field.number == UTI_VERSION) {
          version = (int) field.varint;
        }
      }
      if (id < 0 || version < 0) {
        throw new IllegalArgumentException("an inline update without its id or version");
      }
      return new Update(bytes, fields, id, version);
    }

    private List<Field> delta() {
      for (Field field : fields) {
        if (field.number == UTI_DELTA) {
          return Field.parse(field.value);
        }
      }
      return null;
    }

    /** A delta of snapshots' removals (and statistics' alone besides), and no other field. */
    boolean expiry() {
      if (fields.stream().anyMatch(f -> f.number != UTI_ID && f.number != UTI_VERSION
          && f.number != UTI_DELTA)) {
        return false;
      }
      List<Field> delta = delta();
      if (delta == null) {
        return false;
      }
      boolean removesSnapshots = false;
      for (Field field : delta) {
        if (field.number != DELTA_UPDATES) {
          continue;
        }
        List<Field> oneof = Field.parse(field.value);
        if (oneof.size() != 1 || !UPDATE_REMOVALS.contains(oneof.get(0).number)) {
          return false;
        }
        removesSnapshots |= oneof.get(0).number == UPDATE_REMOVE_SNAPSHOTS;
      }
      return removesSnapshots;
    }

    Set<Long> removedSnapshots() {
      Set<Long> ids = new HashSet<>();
      for (Field field : delta()) {
        if (field.number != DELTA_UPDATES) {
          continue;
        }
        Field update = Field.parse(field.value).get(0);
        if (update.number == UPDATE_REMOVE_SNAPSHOTS) {
          for (Field id : Field.parse(update.value)) {
            if (id.number == REMOVE_SNAPSHOTS_IDS && id.wireType == 0) {
              ids.add(id.varint);
            }
          }
        }
      }
      return ids;
    }

    /** This update at {@code version}, every other field as it is; refused unless a delta alone. */
    byte[] renumbered(int newVersion, int entry) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      for (Field field : fields) {
        if (field.number == UTI_VERSION) {
          Field.writeVarint(out, (long) UTI_VERSION << 3);
          Field.writeVarint(out, newVersion);
        } else if (field.number == UTI_ID || field.number == UTI_DELTA) {
          out.writeBytes(field.raw);
        } else {
          throw new IllegalArgumentException("entry " + entry + ": table " + id + "'s update past"
              + " a dropped expiry carries field " + field.number + " (not a delta alone: full"
              + " metadata, brought-back snapshots, a pin), which the rewrite cannot renumber");
        }
      }
      return out.toByteArray();
    }
  }
}
