#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
"""The Spark smoke test on real cloud (docs/ENGINE_INTEGRATION.md, "Spark on real cloud").

A PySpark application, run by spark-submit from a Spark 4.2 distribution with the fork's Iceberg
runtime, a cloud bundle and the catalog's runtime jar (run.sh). It configures four catalogs by
properties alone, over one store: Iceberg's JdbcCatalog on SQLite as the reference, and
FileIOCatalog in pointer, inline-table and inline-list modes. Each scenario runs in every catalog
and must read as the reference does: rows, every snapshot by time travel, and the metadata tables,
with snapshot ids as sequence numbers and paths left out (the build's Lakes.describe).

Roles (one per process):
  scenarios    the scenarios named by --scenarios, in every catalog (local-cluster: two executor
               JVMs, so tables, FileIOs and tasks cross JVMs)
  apps-setup, apps-writer, apps-check
               two applications: two processes, two writer threads each, append and race updates
               through their own FileIOCatalogs over one warehouse; the check reads the end
  sources      add_files, snapshot and migrate from a Hadoop file system's Parquet, with the
               session catalog (SparkSessionCatalog) over the catalog --session-kind
  cleanup      deletes everything the run wrote under --base
  report       compares every result under --out with the reference's (no Spark)

Each (scenario, catalog) writes results/<scenario>/<catalog>.json: its lines, its failed checks
and its error, if any. report writes diffs/ and summary.txt, and exits 1 if anything failed.
"""

import argparse
import difflib
import json
import os
import re
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

KINDS = ["ref", "pointer", "inline", "lists"]
FILEIO = ["pointer", "inline", "lists"]
INLINE = {"inline", "lists"}

# The summary entries two catalogs committing the same changes must agree on (Lakes.SUMMARY).
SUMMARY = {
    "added-data-files", "deleted-data-files", "added-delete-files", "removed-delete-files",
    "added-records", "deleted-records", "added-position-deletes", "removed-position-deletes",
    "added-equality-deletes", "total-records", "total-data-files", "total-delete-files",
    "total-position-deletes", "total-equality-deletes", "changed-partition-count",
}

EVENTS = "(id BIGINT, category STRING, ts TIMESTAMP, amount DECIMAL(10,2))"

WRITERS_PER_APP = 2
APPENDS = 6
UPDATES = 4


class CheckFailed(Exception):
    pass


# ---------------------------------------------------------------------------------------------
# The session and its catalogs


def catalog_properties(args, kind):
    """The properties of catalog `kind`: the store's, then the catalog's own."""
    props = {"io-impl": args.io_impl, "warehouse": f"{args.base}/{kind}"}
    props.update(store_properties(args))
    if kind == "ref":
        props.update({
            "catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
            "uri": f"jdbc:sqlite:{os.path.join(args.out, 'ref.db')}",
            "jdbc.schema-version": "V1",
        })
    else:
        props.update({
            "catalog-impl": "org.apache.iceberg.io.FileIOCatalog",
            # compacting every few commits, and paging old snapshots, as in the build
            "fileio.catalog.max.append.count": "3",
            "fileio.catalog.snapshot.block": "4",
            "fileio.catalog.snapshot.window": "8",
            "fileio.catalog.inline": str(kind in INLINE).lower(),
            "fileio.catalog.inline.manifests": str(kind == "lists").lower(),
        })
        if holds_manifests(args, kind):
            props["fileio.catalog.inline.manifest.content"] = "true"
    return props


def holds_manifests(args, kind):
    """Whether catalog `kind` holds its manifests' content: the inline-list catalog, with
    --manifest-content (Lakes.MANIFEST_CONTENT; docs/INLINE_MANIFESTS.md)."""
    return kind == "lists" and args.manifest_content


def store_properties(args):
    """The FileIO's properties: --prop, and --secret-env read from the environment."""
    props = {}
    for kv in args.prop:
        key, value = kv.split("=", 1)
        props[key] = value
    for kv in args.secret_env:
        key, env = kv.split("=", 1)
        props[key] = os.environ[env]
    return props


def session(args, app):
    from pyspark.sql import SparkSession

    conf = {
        "spark.sql.extensions":
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "4",
        "spark.ui.enabled": "false",
    }
    for kind in KINDS:
        conf[f"spark.sql.catalog.{kind}"] = "org.apache.iceberg.spark.SparkCatalog"
        for key, value in catalog_properties(args, kind).items():
            conf[f"spark.sql.catalog.{kind}.{key}"] = value
    if args.session_kind:
        conf["spark.sql.catalog.spark_catalog"] = "org.apache.iceberg.spark.SparkSessionCatalog"
        for key, value in catalog_properties(args, args.session_kind).items():
            conf[f"spark.sql.catalog.spark_catalog.{key}"] = value
    builder = SparkSession.builder.appName(app)
    for key, value in conf.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


# ---------------------------------------------------------------------------------------------
# Values as text


def fmt(value):
    from pyspark.sql import Row

    if value is None:
        return "null"
    if isinstance(value, Row):
        return "{" + ",".join(f"{k}={fmt(value[k])}" for k in value.__fields__) + "}"
    if isinstance(value, dict):
        items = sorted(value.items(), key=lambda kv: str(kv[0]))
        return "{" + ",".join(f"{fmt(k)}={fmt(v)}" for k, v in items) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(fmt(v) for v in value) + "]"
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    return str(value)


def row_text(row):
    return "[" + ",".join(fmt(row[i]) for i in range(len(row))) + "]"


def jiter(java_iterable):
    it = java_iterable.iterator()
    while it.hasNext():
        yield it.next()


def instant(millis):
    dt = datetime.fromtimestamp(millis // 1000, tz=timezone.utc)
    return f"{dt:%Y-%m-%dT%H:%M:%S}.{millis % 1000:03d}Z"


# ---------------------------------------------------------------------------------------------
# The lake: the session, the store's FileIO and what a scenario asks of them


class Lake:
    def __init__(self, spark, args):
        self.spark = spark
        self.args = args
        self.jvm = spark._jvm
        props = self.jvm.java.util.HashMap()
        for key, value in store_properties(args).items():
            props.put(key, value)
        self.io = self.jvm.org.apache.iceberg.CatalogUtil.loadFileIO(args.io_impl, props, None)
        self.failed = []
        self.uncompared = False

    def close(self):
        self.io.close()

    def sql(self, text):
        return self.spark.sql(text)

    def rows(self, df_or_sql):
        df = self.sql(df_or_sql) if isinstance(df_or_sql, str) else df_or_sql
        return "[" + ", ".join(row_text(r) for r in df.collect()) + "]"

    def sorted(self, df_or_sql):
        df = self.sql(df_or_sql) if isinstance(df_or_sql, str) else df_or_sql
        return "[" + ", ".join(sorted(row_text(r) for r in df.collect())) + "]"

    def check(self, condition, message):
        if not condition:
            self.failed.append(message)

    def table(self, name):
        return self.jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            self.spark._jsparkSession, name)

    @staticmethod
    def metadata_location(table):
        return table.operations().current().metadataFileLocation()

    @staticmethod
    def sequence_numbers(table):
        return {s.snapshotId(): s.sequenceNumber() for s in jiter(table.snapshots())}

    def exists(self, location):
        return self.io.newInputFile(location).exists()

    def store_files(self, prefix):
        """The files under `prefix` (a directory: it ends with a slash), as the store lists them."""
        return {info.location() for info in jiter(self.io.listPrefix(prefix))}

    def put(self, location, data=b"\x01\x02\x03"):
        out = self.io.newOutputFile(location).createOrOverwrite()
        try:
            out.write(bytearray(data))
        finally:
            out.close()

    def describe(self, name):
        """What `name` holds as Spark reads it, in terms every catalog shares (Lakes.describe)."""
        t = self.table(name)
        seq = self.sequence_numbers(t)

        def s(snapshot_id):
            return "-" if snapshot_id is None else f"s{seq.get(snapshot_id)}"

        lines = [
            f"format v{t.operations().current().formatVersion()}",
            f"schema {t.schema().asStruct().toString()}",
            f"spec {t.spec().toString()}",
            f"sort {t.sortOrder().toString()}",
            "rows " + self.sorted(f"SELECT * FROM {name}"),
        ]
        for number, snapshot_id in sorted((n, i) for i, n in seq.items()):
            lines.append(
                f"s{number} rows " + self.sorted(f"SELECT * FROM {name} VERSION AS OF {snapshot_id}"))
        snapshots = []
        for r in self.sql(
                f"SELECT snapshot_id, parent_id, operation, summary FROM {name}.snapshots").collect():
            summary = {k: v for k, v in (r[3] or {}).items() if k in SUMMARY}
            snapshots.append(f"snapshot {s(r[0])} parent {s(r[1])} {r[2]} {fmt(summary)}")
        lines += sorted(snapshots)
        for r in self.sql(
                f"SELECT snapshot_id, parent_id, is_current_ancestor FROM {name}.history "
                "ORDER BY made_current_at").collect():
            lines.append(f"history {s(r[0])} parent {s(r[1])} ancestor {r[2]}")
        for r in self.sql(
                "SELECT name, type, snapshot_id, max_reference_age_in_ms, min_snapshots_to_keep, "
                f"max_snapshot_age_in_ms FROM {name}.refs ORDER BY name").collect():
            lines.append(f"ref {r[0]} {r[1]} {s(r[2])} {r[3]} {r[4]} {r[5]}")
        # metadata tables have a partition column only if some spec of the table partitions it
        partitioned = not self.jvm.org.apache.iceberg.Partitioning.partitionType(t).fields().isEmpty()
        partition = "partition, " if partitioned else ""
        for r in sorted(row_text(x) for x in self.sql(
                f"SELECT content, {partition}record_count, spec_id FROM {name}.files").collect()):
            lines.append("file " + r)
        data_partition = "data_file.partition, " if partitioned else ""
        for r in sorted(row_text(x) for x in self.sql(
                "SELECT status, sequence_number, file_sequence_number, data_file.content, "
                f"{data_partition}data_file.record_count FROM {name}.entries").collect()):
            lines.append("entry " + r)
        for r in self.sql(
                "SELECT content, added_snapshot_id, added_data_files_count, "
                "existing_data_files_count, deleted_data_files_count, added_delete_files_count, "
                "existing_delete_files_count, deleted_delete_files_count, partition_spec_id "
                f"FROM {name}.manifests").collect():
            lines.append(
                f"manifest {r[0]} {s(r[1])} {r[2]}/{r[3]}/{r[4]} {r[5]}/{r[6]}/{r[7]} spec {r[8]}")
        spec_id = ", spec_id" if partitioned else ""
        for r in sorted(row_text(x) for x in self.sql(
                f"SELECT {partition}record_count, file_count, position_delete_record_count, "
                "position_delete_file_count, equality_delete_record_count, "
                f"equality_delete_file_count{spec_id} FROM {name}.partitions").collect()):
            lines.append("partition " + r)
        count = self.sql(f"SELECT * FROM {name}.metadata_log_entries").count()
        lines.append(f"metadata log {count} entries")
        return lines

    def assert_storage(self, kind, name):
        """Where `name`'s metadata is, by the storage mode of catalog `kind` (Lakes.assertStorage)."""
        if kind not in FILEIO:
            return
        t = self.table(name)
        location = self.metadata_location(t)
        self.check(location.startswith("inline://") == (kind in INLINE),
                   f"{name}: metadata at {location}")
        current = t.currentSnapshot()
        if current is not None:
            self.check((current.manifestListLocation() is None) == (kind == "lists"),
                       f"{name}: list at {current.manifestListLocation()}")
            # a manifest with no file, if the catalog holds manifests' content (one it holds may
            # still have a file, an export: Lakes.assertManifestsHeld)
            manifests = [m.path() for m in jiter(current.allManifests(t.io()))]
            if manifests:
                held = any(not self.exists(path) for path in manifests)
                self.check(held == holds_manifests(self.args, kind),
                           f"{name}: manifests held {held}")


# ---------------------------------------------------------------------------------------------
# Scenarios: each runs in catalog `c` and returns its lines (the build's ITs)


def insert_events(lake, t, start):
    lake.sql(
        f"INSERT INTO {t} VALUES "
        f"({start}, 'a', TIMESTAMP '2026-01-01 10:00:00', 1.50), "
        f"({start + 1}, 'b', TIMESTAMP '2026-01-01 11:00:00', 2.25), "
        f"({start + 2}, 'a', TIMESTAMP '2026-01-02 09:30:00', 3.00)")


def lifecycle(lake, c):
    """TableLifecycleIT.writesAndEvolutionReadAlike."""
    from pyspark.sql import functions as F

    t, t2, t3 = f"{c}.lifecycle.events", f"{c}.lifecycle.snapshot_copy", f"{c}.lifecycle.renamed_copy"
    lake.sql(f"CREATE NAMESPACE {c}.lifecycle")
    lake.sql(f"CREATE TABLE {t} {EVENTS} USING iceberg PARTITIONED BY (category, days(ts)) "
             "TBLPROPERTIES ('format-version'='2')")
    insert_events(lake, t, 1)
    insert_events(lake, t, 10)
    lake.sql(f"INSERT INTO {t} SELECT id + 100, category, ts + INTERVAL 1 DAY, amount * 2 FROM {t}")
    lake.sql(f"INSERT OVERWRITE {t} PARTITION (category = 'b') "
             f"SELECT id, ts, amount FROM {t} WHERE category = 'b' AND id > 100")
    lake.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        lake.sql(f"INSERT OVERWRITE {t} SELECT id, category, ts, amount + 1 FROM {t} "
                 "WHERE category = 'a' AND id < 100")
    finally:
        lake.spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
    (lake.spark.table(t).where("category = 'b'").withColumn("id", F.col("id") + 1000)
     .writeTo(t).append())
    (lake.spark.table(t).where("category = 'a' AND id < 10")
     .withColumn("amount", F.col("amount") * 10).writeTo(t).overwritePartitions())
    lake.sql(f"ALTER TABLE {t} ADD COLUMN note STRING")
    lake.sql(f"ALTER TABLE {t} RENAME COLUMN amount TO total")
    lake.sql(f"ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)")
    lake.sql(f"ALTER TABLE {t} WRITE ORDERED BY id")
    lake.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('team'='spark-smoke')")
    lake.sql(f"INSERT INTO {t} VALUES (500, 'c', TIMESTAMP '2026-01-03 00:00:00', 9.99, 'late')")
    lake.sql(f"CREATE TABLE {t2} USING iceberg PARTITIONED BY (category) "
             f"AS SELECT id, category, total FROM {t} WHERE id < 100")
    lake.sql(f"CREATE OR REPLACE TABLE {t2} USING iceberg PARTITIONED BY (category) "
             f"AS SELECT id, category, total, note FROM {t} WHERE id >= 100")
    lake.sql(f"ALTER TABLE {t2} RENAME TO lifecycle.renamed_copy")
    lines = [
        "tables " + lake.sorted(lake.sql(f"SHOW TABLES IN {c}.lifecycle").select("tableName")),
        "properties " + lake.rows(f"SHOW TBLPROPERTIES {t} ('team')"),
    ]
    lines += lake.describe(t)
    lines += lake.describe(t3)
    lake.assert_storage(c, t)
    lake.assert_storage(c, t3)
    return lines


ROW_LEVEL = [
    ("v2_cow", 2, "copy-on-write", "serializable"),
    ("v2_mor", 2, "merge-on-read", "snapshot"),
    ("v3_cow", 3, "copy-on-write", "snapshot"),
    ("v3_mor", 3, "merge-on-read", "serializable"),
]


def rowlevel(lake, c):
    """RowLevelIT: MERGE, UPDATE and DELETE, copy-on-write and merge-on-read, v2 and v3."""
    lake.sql(f"CREATE NAMESPACE {c}.rows")
    lines = []
    for name, version, mode, isolation in ROW_LEVEL:
        t = f"{c}.rows.{name}"
        props = [f"'format-version'='{version}'"]
        for op in ("merge", "update", "delete"):
            props.append(f"'write.{op}.mode'='{mode}'")
            props.append(f"'write.{op}.isolation-level'='{isolation}'")
        lake.sql(f"CREATE TABLE {t} (id INT, region STRING, qty INT, label STRING) USING iceberg "
                 f"PARTITIONED BY (region) TBLPROPERTIES ({', '.join(props)})")
        lake.sql(f"INSERT INTO {t} VALUES (1, 'eu', 10, 'a'), (2, 'eu', 20, 'b'), "
                 "(3, 'us', 30, 'c'), (4, 'us', 40, 'd'), (5, 'ap', 50, 'e'), (6, 'ap', 60, 'f')")
        lake.sql(f"INSERT INTO {t} VALUES (7, 'eu', 70, 'g'), (8, 'us', 80, 'h'), (9, 'ap', 90, 'i')")
        lake.sql(f"UPDATE {t} SET qty = qty + 1 WHERE region = 'eu'")
        lake.sql(f"DELETE FROM {t} WHERE id IN (4, 9)")
        lake.sql(
            f"MERGE INTO {t} target USING (SELECT * FROM VALUES "
            "(1, 'eu', 0, 'gone'), (3, 'us', 333, 'updated'), (10, 'eu', 100, 'new'), "
            "(11, 'ap', 110, 'new') AS source(id, region, qty, label)) source "
            "ON target.id = source.id "
            "WHEN MATCHED AND source.qty = 0 THEN DELETE "
            "WHEN MATCHED THEN UPDATE SET qty = source.qty, label = source.label "
            "WHEN NOT MATCHED THEN INSERT *")
        lake.sql(f"UPDATE {t} SET label = upper(label) WHERE qty > 50")
        lake.sql(f"DELETE FROM {t} WHERE region = 'ap' AND qty < 100")
        lines.append(f"== {name} v{version} {mode} {isolation}")
        lines += lake.describe(t)
        lake.assert_storage(c, t)
    return lines


def reads(lake, c):
    """ReadsIT: time travel, incremental reads, planning on the executors, sealed snapshots."""
    t = f"{c}.reads.readings"
    lake.sql(f"CREATE NAMESPACE {c}.reads")
    lake.sql(f"CREATE TABLE {t} (id INT, sensor STRING, value DOUBLE) USING iceberg "
             "PARTITIONED BY (bucket(2, id)) TBLPROPERTIES ('format-version'='2', "
             "'write.delete.mode'='merge-on-read', 'read.data-planning-mode'='distributed', "
             "'read.delete-planning-mode'='distributed')")
    lake.sql(f"INSERT INTO {t} VALUES (1, 'a', 1.0), (2, 'b', 2.0), (3, 'c', 3.0)")
    first = lake.table(t).currentSnapshot()
    first_id, first_ms = first.snapshotId(), first.timestampMillis()
    lake.sql(f"INSERT INTO {t} VALUES (4, 'a', 4.0), (5, 'b', 5.0)")
    lake.sql(f"ALTER TABLE {t} CREATE TAG early")
    lake.sql(f"DELETE FROM {t} WHERE id = 2")
    after_delete = lake.table(t).currentSnapshot().snapshotId()
    lake.sql(f"ALTER TABLE {t} CREATE BRANCH side")
    lake.sql(f"INSERT INTO {t}.branch_side VALUES (100, 'side', 100.0)")
    for i in range(24):
        # paging (block 4, window 8) seals the first block at the 13th snapshot, and a compaction,
        # which a writer runs 3 to 6 records past the checkpoint, puts its page
        lake.sql(f"INSERT INTO {t} VALUES ({10 + i}, 'm', {i}.5)")
    last_id = lake.table(t).currentSnapshot().snapshotId()
    incremental = (lake.spark.read.format("iceberg")
                   .option("start-snapshot-id", str(first_id))
                   .option("end-snapshot-id", str(last_id)).load(t))
    lines = [
        "current " + lake.sorted(f"SELECT * FROM {t}"),
        "first by id " + lake.sorted(f"SELECT * FROM {t} VERSION AS OF {first_id}"),
        "first by time " + lake.sorted(f"SELECT * FROM {t} TIMESTAMP AS OF '{instant(first_ms)}'"),
        "tag " + lake.sorted(f"SELECT * FROM {t} VERSION AS OF 'early'"),
        "branch " + lake.sorted(f"SELECT * FROM {t}.branch_side"),
        "incremental " + lake.sorted(incremental),
        "aggregate " + lake.sorted(f"SELECT sensor, count(*), sum(value) FROM {t} "
                                   f"VERSION AS OF {after_delete} GROUP BY sensor"),
    ]
    lines += lake.describe(t)
    lake.assert_storage(c, t)
    if c in INLINE:
        pages = lake.store_files(f"{lake.args.base}/{c}/catalog.committed/")
        lake.check(any("/snap." in p for p in pages), f"{c}: no snapshot page in {sorted(pages)}")
    return lines


def refs(lake, c):
    """RefsIT: write-audit-publish and the ref procedures."""
    t, ident = f"{c}.wap.orders", "wap.orders"
    lake.sql(f"CREATE NAMESPACE {c}.wap")
    lake.sql(f"CREATE TABLE {t} (id INT, item STRING) USING iceberg "
             "TBLPROPERTIES ('format-version'='2', 'write.wap.enabled'='true')")
    lake.sql(f"INSERT INTO {t} VALUES (1, 'a'), (2, 'b')")
    first = lake.table(t).currentSnapshot().snapshotId()
    lake.sql(f"ALTER TABLE {t} CREATE BRANCH audit RETAIN 7 DAYS "
             "WITH SNAPSHOT RETENTION 2 SNAPSHOTS")
    lines = []
    conf = lake.spark.conf
    conf.set("spark.wap.branch", "audit")
    try:
        lake.sql(f"INSERT INTO {t} VALUES (3, 'c')")
        lake.sql(f"DELETE FROM {t} WHERE id = 1")
        lines.append("audit while writing " + lake.sorted(f"SELECT * FROM {t}"))
    finally:
        conf.unset("spark.wap.branch")
    lines.append("main before publish " + lake.sorted(f"SELECT * FROM {t}"))
    lake.sql(f"CALL {c}.system.fast_forward('{ident}', 'main', 'audit')")
    lines.append("main after fast-forward " + lake.sorted(f"SELECT * FROM {t}"))
    for wap_id, row in (("w1", "(4, 'd')"), ("w2", "(5, 'e')")):
        conf.set("spark.wap.id", wap_id)
        try:
            lake.sql(f"INSERT INTO {t} VALUES {row}")
        finally:
            conf.unset("spark.wap.id")
    lines.append("main with two staged " + lake.sorted(f"SELECT * FROM {t}"))
    lake.sql(f"CALL {c}.system.publish_changes('{ident}', 'w1')")
    staged = lake.sql(
        f"SELECT snapshot_id FROM {t}.snapshots WHERE summary['wap.id'] = 'w2'").first()[0]
    lake.sql(f"CALL {c}.system.cherrypick_snapshot('{ident}', {staged})")
    lines.append("main after publishing " + lake.sorted(f"SELECT * FROM {t}"))
    lake.sql(f"ALTER TABLE {t} CREATE TAG published RETAIN 30 DAYS")
    lake.sql(f"ALTER TABLE {t} CREATE TAG scratch")
    lake.sql(f"CALL {c}.system.rollback_to_snapshot('{ident}', {first})")
    lines.append("main rolled back " + lake.sorted(f"SELECT * FROM {t}"))
    published = lake.table(t).refs().get("published").snapshotId()
    lake.sql(f"CALL {c}.system.set_current_snapshot('{ident}', {published})")
    lake.sql(f"ALTER TABLE {t} DROP TAG scratch")
    lake.sql(f"ALTER TABLE {t} REPLACE BRANCH audit AS OF VERSION {first}")
    lake.sql(f"INSERT INTO {t}.branch_audit VALUES (9, 'z')")
    lake.sql(f"ALTER TABLE {t} CREATE BRANCH doomed")
    lake.sql(f"ALTER TABLE {t} DROP BRANCH doomed")
    lines.append("audit " + lake.sorted(f"SELECT * FROM {t} VERSION AS OF 'audit'"))
    lines += lake.describe(t)
    lake.assert_storage(c, t)
    return lines


STOCK = ("CREATE TABLE {t} (id INT, region STRING, qty INT) USING iceberg PARTITIONED BY (region) "
         "TBLPROPERTIES ('format-version'='2', {props})")


def fill(lake, t, rounds):
    for i in range(rounds):
        lake.sql(f"INSERT INTO {t} VALUES ({i * 3}, 'eu', {i}), ({i * 3 + 1}, 'us', {i}), "
                 f"({i * 3 + 2}, 'ap', {i})")


def maintenance(lake, c):
    """ProceduresIT.rewritesAndExpiryReadAlike."""
    t = f"{c}.maint.stock"
    lake.sql(f"CREATE NAMESPACE {c}.maint")
    lake.sql(STOCK.format(t=t, props="'write.delete.mode'='merge-on-read', "
                                     "'write.update.mode'='merge-on-read'"))
    fill(lake, t, 6)
    lake.sql(f"DELETE FROM {t} WHERE id % 4 = 0")
    lake.sql(f"UPDATE {t} SET qty = qty * 10 WHERE region = 'us'")
    lake.sql(f"DELETE FROM {t} WHERE id = 7")
    lines = [
        "rewrite_position_delete_files " + lake.rows(lake.sql(
            f"CALL {c}.system.rewrite_position_delete_files(table => 'maint.stock', "
            "options => map('rewrite-all', 'true'))")
            .select("rewritten_delete_files_count", "added_delete_files_count")),
        "rewrite_data_files " + lake.rows(lake.sql(
            f"CALL {c}.system.rewrite_data_files(table => 'maint.stock', "
            "options => map('min-input-files', '2', 'delete-file-threshold', '1'))")
            .select("rewritten_data_files_count", "added_data_files_count",
                    "failed_data_files_count")),
        "rewrite_manifests " + lake.rows(f"CALL {c}.system.rewrite_manifests('maint.stock')"),
        "rows after rewrites " + lake.sorted(f"SELECT * FROM {t}"),
    ]
    fill(lake, t, 2)
    lists = {s.snapshotId(): s.manifestListLocation() for s in jiter(lake.table(t).snapshots())}
    cutoff = instant(int(time.time() * 1000) + 1000)
    expired = lake.sql(f"CALL {c}.system.expire_snapshots(table => 'maint.stock', "
                       f"older_than => TIMESTAMP '{cutoff}', retain_last => 3)").first()
    table = lake.table(t)
    for kept in jiter(table.snapshots()):
        lists.pop(kept.snapshotId(), None)
    # an inline list is no file: the expiry deletes one per expired snapshot that has one
    deleted_lists = expired["deleted_manifest_lists_count"]
    lake.check(deleted_lists == sum(1 for v in lists.values() if v is not None),
               f"list files deleted: {deleted_lists} of {lists}")
    lake.check(all(v is None for v in lists.values()) == (c == "lists"),
               f"expired lists inline: {lists}")
    for gone in (v for v in lists.values() if v is not None):
        lake.check(not lake.exists(gone), f"expired list left: {gone}")
    counts = {k: v for k, v in expired.asDict().items() if k != "deleted_manifest_lists_count"}
    lines.append("expire_snapshots " + fmt(counts))
    lines += lake.describe(t)
    for r in lake.sql(f"SELECT file_path FROM {t}.all_files").collect():
        lake.check(lake.exists(r[0]), f"missing data file {r[0]}")
    for r in lake.sql(f"SELECT path FROM {t}.all_manifests").collect():
        lake.check(lake.exists(r[0]), f"missing manifest {r[0]}")
    lake.check(len(list(jiter(table.snapshots()))) == 3, "snapshots kept")
    lake.assert_storage(c, t)
    return lines


def statistics(lake, c):
    """ProceduresIT.statisticsReadAlike."""
    t = f"{c}.stats.stock"
    lake.sql(f"CREATE NAMESPACE {c}.stats")
    lake.sql(STOCK.format(t=t, props="'write.delete.mode'='merge-on-read'"))
    fill(lake, t, 4)
    lake.sql(f"DELETE FROM {t} WHERE id = 5")
    lake.sql(f"CALL {c}.system.compute_table_stats('stats.stock')")
    lake.sql(f"CALL {c}.system.compute_partition_stats('stats.stock')")
    fill(lake, t, 1)
    lake.sql(f"CALL {c}.system.compute_partition_stats('stats.stock')")
    table = lake.table(t)
    seq = lake.sequence_numbers(table)
    lines = []
    for f in jiter(table.statisticsFiles()):
        lake.check(lake.exists(f.path()), f"missing statistics {f.path()}")
        for blob in jiter(f.blobMetadata()):
            props = dict(sorted((k, blob.properties().get(k)) for k in jiter(blob.properties().keySet())))
            lines.append(f"statistics s{seq.get(f.snapshotId())} {blob.type()} fields "
                         f"{blob.fields().toString()} {fmt(props)}")
    for f in jiter(table.partitionStatisticsFiles()):
        lake.check(lake.exists(f.path()), f"missing partition statistics {f.path()}")
        lines.append(f"partition statistics s{seq.get(f.snapshotId())}")
    lines.sort()
    lines += lake.describe(t)
    lake.assert_storage(c, t)
    return lines


def changelog(lake, c):
    """ProceduresIT.changelogViewsReadAlike."""
    t = f"{c}.changes.stock"
    lake.sql(f"CREATE NAMESPACE {c}.changes")
    lake.sql(STOCK.format(t=t, props="'write.update.mode'='copy-on-write'"))
    fill(lake, t, 2)
    start = lake.table(t).currentSnapshot().snapshotId()
    lake.sql(f"UPDATE {t} SET qty = 100 WHERE id = 1")
    lake.sql(f"DELETE FROM {t} WHERE region = 'ap'")
    fill(lake, t, 1)
    view = f"changes_{c}"
    lake.sql(f"CALL {c}.system.create_changelog_view(table => 'changes.stock', "
             f"changelog_view => '{view}', options => map('start-snapshot-id', '{start}'), "
             "identifier_columns => array('id'), compute_updates => true)")
    lines = ["changelog " + lake.rows(
        f"SELECT id, region, qty, _change_type, _change_ordinal FROM {view} "
        "ORDER BY _change_ordinal, id, _change_type")]
    lines += lake.describe(t)
    return lines


def orphans(lake, c):
    """OrphanFilesIT, through Iceberg's action (the procedure refuses a cutoff within a day, and
    these orphans are seconds old): it deletes exactly the files no version of the table reaches.
    A real store lists, so the reference runs it too."""
    t = f"{c}.orphans.stock"
    lake.sql(f"CREATE NAMESPACE {c}.orphans")
    lake.sql(STOCK.format(t=t, props="'write.delete.mode'='merge-on-read'"))
    for i in range(5):
        lake.sql(f"INSERT INTO {t} VALUES ({2 * i}, 'eu', {i}), ({2 * i + 1}, 'us', {i})")
    lake.sql(f"DELETE FROM {t} WHERE id = 3")
    lake.sql(f"CALL {c}.system.compute_table_stats('orphans.stock')")
    lake.sql(f"CALL {c}.system.rewrite_manifests('orphans.stock')")
    rows = lake.sorted(f"SELECT * FROM {t}")
    table = lake.table(t)
    location = table.location()
    names = ["data/region=eu/orphan-data.parquet", "data/orphan-delete.parquet",
             "metadata/orphan-manifest.avro", "metadata/snap-orphan-list.avro",
             "metadata/00099-orphan.metadata.json"]
    for name in names:
        lake.put(f"{location}/{name}")
    before = lake.store_files(location + "/")
    actions = lake.jvm.org.apache.iceberg.spark.actions.SparkActions.get(lake.spark._jsparkSession)
    result = (actions.deleteOrphanFiles(table)
              .olderThan(int(time.time() * 1000) + 5 * 60 * 1000)
              .usePrefixListing(True)
              .execute())
    removed = sorted(loc[len(location) + 1:] for loc in jiter(result.orphanFileLocations()))
    lake.check(removed == sorted(names), f"removed {removed}")
    left = lake.store_files(location + "/")
    lake.check(left == before - {f"{location}/{n}" for n in names},
               f"left {sorted(left ^ before)} changed")
    lake.check(lake.sorted(f"SELECT * FROM {t}") == rows, "rows changed")
    for r in lake.sql(f"SELECT file_path FROM {t}.all_files").collect():
        lake.check(r[0] in left, f"reachable file gone: {r[0]}")
    return [f"removed {removed}", "rows " + rows]


def rewrite_path(lake, c):
    """RewriteTablePathIT: a pointer table's paths rewrite as the reference's; an inline table's
    fail before anything is written (errata D4)."""
    t = f"{c}.moves.stock"
    lake.sql(f"CREATE NAMESPACE {c}.moves")
    lake.sql(f"CREATE TABLE {t} (id INT, region STRING) USING iceberg")
    lake.sql(f"INSERT INTO {t} VALUES (1, 'eu'), (2, 'us')")
    lake.sql(f"INSERT INTO {t} VALUES (3, 'ap')")
    location = lake.table(t).location()
    call = (f"CALL {c}.system.rewrite_table_path(table => 'moves.stock', "
            f"source_prefix => '{location}', target_prefix => '{location}-moved', "
            f"staging_location => '{location}-staging')")
    if c in INLINE:
        lake.uncompared = True  # refused where the reference rewrites: held to its checks alone
        try:
            lake.sql(call).collect()
            lake.check(False, "an inline table's path rewrote")
        except Exception as e:  # noqa: BLE001: Spark wraps the JVM's exception
            text = str(e)
            lake.check("is not a valid metadata file" in text and "inline://moves.stock#" in text,
                       f"failed otherwise: {text[:300]}")
        lake.check(not lake.store_files(f"{location}-staging/"), "staging written")
        return ["inline: refused"]
    row = lake.sql(call).first()
    staged = lake.store_files(f"{location}-staging/")
    lake.check(any(f.endswith(".metadata.json") for f in staged), f"staged {sorted(staged)}")
    lake.check(any(f.endswith("file-list") for f in staged), f"staged {sorted(staged)}")
    return [f"latest {row[0][:6]}"]


def views(lake, c):
    """ViewsIT: views through Spark SQL, in the catalog's namespace (USE)."""
    lake.sql(f"CREATE NAMESPACE {c}.views")
    lake.sql(f"CREATE TABLE {c}.views.sales (id INT, region STRING, qty INT) USING iceberg")
    lake.sql(f"INSERT INTO {c}.views.sales VALUES (1, 'eu', 5), (2, 'us', 7), (3, 'eu', 11), "
             "(4, 'ap', 1)")
    lines = []
    lake.sql(f"USE {c}.views")
    try:
        lake.sql("CREATE VIEW totals AS SELECT region, sum(qty) AS total FROM sales GROUP BY region")
        lines.append("totals " + lake.sorted("SELECT * FROM totals"))
        lake.sql("CREATE OR REPLACE VIEW totals (region, total COMMENT 'units') COMMENT 'by region' "
                 "AS SELECT region, sum(qty) AS units FROM sales WHERE qty > 1 GROUP BY region")
        lake.sql("ALTER VIEW totals SET TBLPROPERTIES ('team'='sales', 'tier'='gold')")
        lake.sql("ALTER VIEW totals UNSET TBLPROPERTIES ('tier')")
        lake.sql("CREATE VIEW doomed AS SELECT 1 AS one")
        lake.sql("DROP VIEW doomed")
        lake.sql("ALTER VIEW totals RENAME TO views.region_totals")
        lake.sql("CREATE VIEW big AS SELECT * FROM region_totals WHERE total > 6")
        lake.sql("INSERT INTO sales VALUES (5, 'ap', 9)")
        lines.append("views " + lake.sorted(lake.sql("SHOW VIEWS").select("viewName")))
        lines.append("region_totals " + lake.sorted("SELECT * FROM region_totals"))
        lines.append("big " + lake.sorted("SELECT * FROM big"))
        lines.append("properties " + lake.rows("SHOW TBLPROPERTIES region_totals ('team')"))
    finally:
        lake.spark.catalog.setCurrentCatalog("spark_catalog")
    spark_catalog = lake.spark._jsparkSession.sessionState().catalogManager().catalog(c)
    field = spark_catalog.getClass().getDeclaredField("asViewCatalog")
    field.setAccessible(True)
    view_catalog = field.get(spark_catalog)
    def ident(namespace, name):  # TableIdentifier.of takes varargs, which py4j cannot pass
        return lake.jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"{namespace}.{name}")

    for name in ("region_totals", "big"):
        view = view_catalog.loadView(ident("views", name))
        lines.append(f"{name} versions {view.history().size()}")
        for version in jiter(view.versions()):
            schema = view.schemas().get(version.schemaId())
            lines.append(f"{name} v{version.versionId()} {version.representations().toString()} "
                         f"schema {schema.asStruct().toString()} "
                         f"namespace {version.defaultNamespace().toString()}")
        props = {k: view.properties().get(k) for k in jiter(view.properties().keySet())
                 if not k.startswith("engine-") and k != "create_version"}
        lines.append(f"{name} properties {fmt(props)}")
    lake.check(not view_catalog.viewExists(ident("views", "doomed")), "doomed exists")
    return lines


def purge(lake, c):
    """TableLifecycleIT.dropTablePurgeDeletesEveryFileOfTheTable (E4)."""
    t = f"{c}.purge.events"
    lake.sql(f"CREATE NAMESPACE {c}.purge")
    lake.sql(f"CREATE TABLE {t} {EVENTS} USING iceberg PARTITIONED BY (category) "
             "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')")
    for i in range(4):
        insert_events(lake, t, i * 10)
    lake.sql(f"DELETE FROM {t} WHERE id = 11")
    location = lake.table(t).location()
    content = lake.sql(f"SELECT * FROM {t}.all_files").count()
    manifests = lake.sql(f"SELECT * FROM {t}.all_manifests").count()
    files = {r[0] for r in lake.sql(f"SELECT file_path FROM {t}.all_files").collect()}
    files |= {r[0] for r in lake.sql(f"SELECT path FROM {t}.all_manifests").collect()}
    lake.check(files and all(lake.exists(f) for f in files), "table files exist")
    lake.check(bool(lake.store_files(location + "/")), "the store lists the table")
    lake.sql(f"DROP TABLE {t} PURGE")
    lake.check(not lake.sql(f"SHOW TABLES IN {c}.purge").collect(), "table still listed")
    left = lake.store_files(location + "/")
    lake.check(not left, f"what is left of the table: {sorted(left)[:5]}")
    return [f"purged {content} data and delete files, {manifests} manifests"]


def register(lake, c):
    """TableLifecycleIT.aDroppedTableRegistersFromItsMetadataFile."""
    t = f"{c}.registry.events"
    lake.sql(f"CREATE NAMESPACE {c}.registry")
    lake.sql(f"CREATE TABLE {t} {EVENTS} USING iceberg PARTITIONED BY (category)")
    insert_events(lake, t, 1)
    insert_events(lake, t, 20)
    lake.sql(f"UPDATE {t} SET amount = 0 WHERE id = 21")
    before = lake.describe(t)
    table = lake.table(t)
    current = lake.metadata_location(table)
    location = table.location()
    lake.sql(f"DROP TABLE {t}")
    if c in INLINE:
        written = sorted(f for f in lake.store_files(location + "/metadata/")
                         if f.endswith(".metadata.json"))
        lake.check(bool(written), "the drop wrote no metadata file")
        metadata = written[-1] if written else current
    else:
        metadata = current
    lake.check(lake.exists(metadata), f"{metadata} missing")
    lake.sql(f"CALL {c}.system.register_table(table => 'registry.events', "
             f"metadata_file => '{metadata}')")
    after = lake.describe(t)
    if c in INLINE:
        # the file a drop writes for an inline table names no inline version in its log
        # (docs/ENGINE_INTEGRATION.md E7), and this table was inline from its create: the
        # registered table, inline again, has its own version alone in its log
        log = [r[0] for r in lake.sql(f"SELECT file FROM {t}.metadata_log_entries").collect()]
        own = lake.metadata_location(lake.table(t))
        lake.check(log == [own], f"the registered table's metadata log: {log}, not [{own}]")
        lake.check(without_metadata_log(after) == without_metadata_log(before),
                   "the registered table reads otherwise")
    else:
        lake.check(after == before, "the registered table reads otherwise")
    # compared across catalogs without the log's length, which differs by kind as above
    return without_metadata_log(after)


def without_metadata_log(lines):
    """`lines` of Lake.describe but the metadata log's length."""
    return [line for line in lines if not line.startswith("metadata log ")]


def streaming(lake, c):
    """StreamingIT: a file source streamed into a table, and the table streamed into another,
    each run three times from its checkpoint (local: the executors are on this host)."""
    schema = "id INT, kind STRING"
    events, copy = f"{c}.streams.events", f"{c}.streams.copy"
    lake.sql(f"CREATE NAMESPACE {c}.streams")
    lake.sql(f"CREATE TABLE {events} ({schema}) USING iceberg PARTITIONED BY (kind)")
    lake.sql(f"CREATE TABLE {copy} ({schema}) USING iceberg")
    root = os.path.join(lake.args.out, "streaming", c)
    source = os.path.join(root, "input")
    os.makedirs(source, exist_ok=True)
    for batch in range(3):
        with open(os.path.join(source, f"batch-{batch}.json"), "w") as f:
            for i in range(4):
                f.write(json.dumps({"id": batch * 10 + i, "kind": "x" if i % 2 == 0 else "y"}) + "\n")
        (lake.spark.readStream.schema(schema).json(source).writeStream.format("iceberg")
         .outputMode("append").trigger(availableNow=True)
         .option("checkpointLocation", os.path.join(root, "sink")).toTable(events)
         .awaitTermination())
        (lake.spark.readStream.format("iceberg").load(events).writeStream.format("iceberg")
         .outputMode("append").trigger(availableNow=True)
         .option("checkpointLocation", os.path.join(root, "source")).toTable(copy)
         .awaitTermination())
    lines = ["events " + lake.sorted(f"SELECT * FROM {events}"),
             "copy " + lake.sorted(f"SELECT * FROM {copy}")]
    for name in (events, copy):
        table = lake.table(name)
        epochs = [table.snapshot(i).summary().get("spark.sql.streaming.epochId")
                  for _, i in sorted((n, i) for i, n in lake.sequence_numbers(table).items())]
        lines.append(f"epochs {epochs}")
    lines += lake.describe(events)
    lines += lake.describe(copy)
    return lines


SCENARIOS = {
    "lifecycle": lifecycle,
    "rowlevel": rowlevel,
    "reads": reads,
    "refs": refs,
    "maintenance": maintenance,
    "statistics": statistics,
    "changelog": changelog,
    "orphans": orphans,
    "rewrite_path": rewrite_path,
    "views": views,
    "purge": purge,
    "register": register,
    "streaming": streaming,
}


# ---------------------------------------------------------------------------------------------
# Hadoop sources: add_files, snapshot, migrate


def sources(lake, c):
    """Parquet a Hadoop file system wrote (the store's connector), brought into catalog `c`:
    add_files from a partitioned directory, snapshot and migrate from session-catalog tables. The
    session catalog is a SparkSessionCatalog over `c`'s warehouse (--session-kind), as migrate
    requires. A snapshot's target is named in full: unqualified, it is the source's catalog. A
    migrated table is the session catalog's, read through it: a JdbcCatalog keeps its tables
    under its own name, so the reference's `c` does not see the session catalog's."""
    base = f"{lake.args.base}/sources/{c}"
    data = lake.spark.createDataFrame(
        [(i, ["eu", "us", "ap"][i % 3], i * 10) for i in range(12)], "id INT, region STRING, qty INT")
    lake.sql(f"CREATE NAMESPACE {c}.sources")
    lake.sql(f"CREATE NAMESPACE IF NOT EXISTS {c}.default")

    data.write.partitionBy("region").parquet(f"{base}/add")
    lake.sql(f"CREATE TABLE {c}.sources.added (id INT, qty INT, region STRING) USING iceberg "
             "PARTITIONED BY (region)")
    added = lake.sql(f"CALL {c}.system.add_files(table => 'sources.added', "
                     f"source_table => '`parquet`.`{base}/add`')").first()
    lake.sql(f"INSERT INTO {c}.sources.added VALUES (100, 1, 'eu')")
    lines = [f"add_files {fmt(added.asDict())}"] + lake.describe(f"{c}.sources.added")

    data.write.parquet(f"{base}/snap")
    lake.sql(f"CREATE TABLE spark_catalog.default.src_snap (id INT, region STRING, qty INT) "
             f"USING parquet LOCATION '{base}/snap'")
    snap = lake.sql(f"CALL {c}.system.snapshot(source_table => 'spark_catalog.default.src_snap', "
                    f"table => '{c}.sources.snap')").first()
    lake.sql(f"DELETE FROM {c}.sources.snap WHERE id < 3")
    lines.append(f"snapshot {fmt(snap.asDict())}")
    lines.append("source after snapshot " + lake.sorted("SELECT * FROM spark_catalog.default.src_snap"))
    lines += lake.describe(f"{c}.sources.snap")

    data.write.parquet(f"{base}/migrate")
    lake.sql(f"CREATE TABLE spark_catalog.default.src_mig (id INT, region STRING, qty INT) "
             f"USING parquet LOCATION '{base}/migrate'")
    migrated = lake.sql("CALL spark_catalog.system.migrate('default.src_mig')").first()
    mig = "spark_catalog.default.src_mig"
    lake.sql(f"INSERT INTO {mig} VALUES (200, 'ap', 2)")
    lines.append(f"migrate {fmt(migrated.asDict())}")
    lines += lake.describe(mig)
    if c in FILEIO:
        # the session catalog's table is a table of `c`'s warehouse
        lake.check(lake.sorted(f"SELECT * FROM {c}.default.src_mig") == lake.sorted(
            f"SELECT * FROM {mig}"), f"{c}.default.src_mig reads as {mig}")
    for name in (f"{c}.sources.added", f"{c}.sources.snap", mig):
        lake.assert_storage(c, name)
        for r in lake.sql(f"SELECT file_path FROM {name}.all_files").collect():
            lake.check(lake.exists(r[0]), f"missing {r[0]}")
    return lines


# ---------------------------------------------------------------------------------------------
# Two applications


def java_classes(error):
    names = []
    java = getattr(error, "java_exception", None) or getattr(error, "_origin", None)
    while java is not None:
        names.append(java.getClass().getName())
        java = java.getCause()
    return names


def conflict(error):
    """The Iceberg conflict a failed statement carries, or None."""
    text = " ".join(java_classes(error)) + " " + str(error)
    for name in ("ValidationException", "CommitFailedException"):
        if name in text:
            return name
    return None


def apps_setup(lake, c):
    lake.sql(f"CREATE NAMESPACE {c}.apps")
    retries = ("'commit.retry.num-retries'='50', 'commit.retry.min-wait-ms'='10', "
               "'commit.retry.max-wait-ms'='500'")
    lake.sql(f"CREATE TABLE {c}.apps.counters (writer INT, n INT) USING iceberg "
             f"PARTITIONED BY (writer) TBLPROPERTIES ({retries})")
    lake.sql(f"CREATE TABLE {c}.apps.balance (id INT, amount INT) USING iceberg "
             "TBLPROPERTIES ('format-version'='2', 'write.update.mode'='copy-on-write', "
             f"'write.update.isolation-level'='serializable', {retries})")
    lake.sql(f"INSERT INTO {c}.apps.balance VALUES (1, 0)")
    return ["set up"]


def apps_writer(lake, c):
    """This application's writers, on threads: appends that must all land, and updates of one row
    that race the other application's."""
    updated, conflicts, errors = [0], {}, []
    lock = threading.Lock()

    def write(writer):
        try:
            for i in range(APPENDS):
                lake.sql(f"INSERT INTO {c}.apps.counters VALUES ({writer}, {i})")
                if i < UPDATES:
                    try:
                        lake.sql(f"UPDATE {c}.apps.balance SET amount = amount + 1")
                        with lock:
                            updated[0] += 1
                    except Exception as e:  # noqa: BLE001
                        name = conflict(e)
                        if name is None:
                            raise
                        with lock:
                            conflicts[name] = conflicts.get(name, 0) + 1
        except Exception:  # noqa: BLE001
            errors.append(traceback.format_exc())

    first = lake.args.writer * WRITERS_PER_APP
    threads = [threading.Thread(target=write, args=(w,))
               for w in range(first, first + WRITERS_PER_APP)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    if errors:
        raise RuntimeError("\n".join(errors))
    return [json.dumps({"updated": updated[0], "conflicts": conflicts})]


def apps_check(lake, c):
    """The two applications' writes, read by a third: a serial run of the writes that succeeded."""
    updated, conflicts = 0, {}
    for w in range(2):
        with open(os.path.join(lake.args.out, "results", f"apps-writer{w}", f"{c}.json")) as f:
            result = json.load(f)
        lake.check(result["error"] is None, f"writer {w} failed")
        if result["lines"]:
            counts = json.loads(result["lines"][0])
            updated += counts["updated"]
            for k, v in counts["conflicts"].items():
                conflicts[k] = conflicts.get(k, 0) + v
    writers = 2 * WRITERS_PER_APP
    expected = sorted(f"[{w},{i}]" for w in range(writers) for i in range(APPENDS))
    got = sorted(row_text(r) for r in lake.sql(f"SELECT * FROM {c}.apps.counters").collect())
    lake.check(got == expected, f"counters {got}")
    balance = [row_text(r) for r in lake.sql(f"SELECT * FROM {c}.apps.balance").collect()]
    lake.check(balance == [f"[1,{updated}]"], f"balance {balance} after {updated} updates")
    counters = lake.table(f"{c}.apps.counters")
    lake.check(len(list(jiter(counters.snapshots()))) == writers * APPENDS, "counter snapshots")
    overwrites = sum(1 for s in jiter(lake.table(f"{c}.apps.balance").snapshots())
                     if s.operation() == "overwrite")
    lake.check(overwrites == updated, f"{overwrites} overwrites for {updated} updates")
    lake.check(updated > 0, "no update succeeded")
    lake.assert_storage(c, f"{c}.apps.counters")
    return [f"updated {updated}, conflicts {conflicts}"]


# ---------------------------------------------------------------------------------------------
# Running and reporting


def result_path(out, scenario, kind):
    return os.path.join(out, "results", scenario, f"{kind}.json")


def run_one(lake, scenario, kind, fn):
    lake.failed = []
    lake.uncompared = False
    start = time.time()
    lines, error = None, None
    try:
        lines = fn(lake, kind)
    except Exception:  # noqa: BLE001: recorded, and the run goes on
        error = traceback.format_exc()
    finally:
        try:
            lake.spark.catalog.setCurrentCatalog("spark_catalog")
        except Exception:  # noqa: BLE001
            pass
    result = {"lines": lines, "error": error, "checks": lake.failed,
              "compare": not lake.uncompared, "seconds": round(time.time() - start, 1)}
    path = result_path(lake.args.out, scenario, kind)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(result, f, indent=1)
    verdict = "error" if error else ("checks failed" if lake.failed else "done")
    print(f"[smoke] {scenario} {kind}: {verdict} in {result['seconds']} s", flush=True)
    if error:
        print(error, file=sys.stderr, flush=True)


def exception_line(error):
    """The line of a traceback that names its exception (a Spark error's also carries the JVM's
    stack)."""
    lines = error.strip().splitlines()
    for line in lines:
        if re.match(r"^[\w.]+(Error|Exception)\b", line):
            return line[:300]
    return lines[-1][:300]


def report(out):
    """Every result under `out` against the reference's: summary.txt, diffs/, and exit 1 on any
    failure."""
    root = os.path.join(out, "results")
    failures = 0
    table = []
    for scenario in sorted(os.listdir(root)):
        results = {}
        for name in os.listdir(os.path.join(root, scenario)):
            with open(os.path.join(root, scenario, name)) as f:
                results[name[:-len(".json")]] = json.load(f)
        ref = results.get("ref")
        cells = []
        for kind in KINDS:
            r = results.get(kind)
            if r is None:
                cells.append("-")
                continue
            if r["error"]:
                verdict = "ERROR"
            elif r["checks"]:
                verdict = f"CHECKS({len(r['checks'])})"
            elif kind == "ref" or ref is None or not r.get("compare", True):
                verdict = "ok"
            elif ref["error"] or ref["lines"] is None:
                verdict = "no-ref"
            elif r["lines"] == ref["lines"]:
                verdict = "same"
            else:
                verdict = "DIFFERS"
                os.makedirs(os.path.join(out, "diffs"), exist_ok=True)
                with open(os.path.join(out, "diffs", f"{scenario}-{kind}.diff"), "w") as f:
                    f.writelines(difflib.unified_diff(
                        [line + "\n" for line in ref["lines"]],
                        [line + "\n" for line in r["lines"]], "ref", kind))
            if verdict not in ("ok", "same"):
                failures += 1
            cells.append(f"{verdict} {r['seconds']}s")
        table.append((scenario, cells))
    width = max([len("scenario")] + [len(s) for s, _ in table])
    lines = [f"{'scenario':<{width}}  " + "  ".join(f"{k:<16}" for k in KINDS)]
    for scenario, cells in table:
        lines.append(f"{scenario:<{width}}  " + "  ".join(f"{c:<16}" for c in cells))
    lines.append(f"{failures} failed")
    for scenario in sorted(os.listdir(root)):
        for name in sorted(os.listdir(os.path.join(root, scenario))):
            with open(os.path.join(root, scenario, name)) as f:
                r = json.load(f)
            for check in r["checks"]:
                lines.append(f"  {scenario} {name[:-5]}: {check}")
            if r["error"]:
                lines.append(f"  {scenario} {name[:-5]}: {exception_line(r['error'])}")
    text = "\n".join(lines) + "\n"
    with open(os.path.join(out, "summary.txt"), "w") as f:
        f.write(text)
    print(text, end="")
    return 1 if failures else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--role", required=True,
                        choices=["scenarios", "apps-setup", "apps-writer", "apps-check",
                                 "sources", "cleanup", "report"])
    parser.add_argument("--out", required=True, help="this store's results directory")
    parser.add_argument("--base", help="where the catalogs' warehouses go: <base>/<catalog>")
    parser.add_argument("--io-impl", help="the store's FileIO")
    parser.add_argument("--prop", action="append", default=[], help="a FileIO property k=v")
    parser.add_argument("--secret-env", action="append", default=[],
                        help="a FileIO property k=ENV, its value read from the environment")
    parser.add_argument("--scenarios", default=",".join(SCENARIOS))
    parser.add_argument("--session-kind", choices=KINDS)
    parser.add_argument("--writer", type=int, default=0)
    parser.add_argument("--manifest-content", action="store_true",
                        help="the inline-list catalog holds its manifests' content")
    args = parser.parse_args()
    os.makedirs(args.out, exist_ok=True)
    if args.role == "report":
        sys.exit(report(args.out))

    spark = session(args, f"spark-smoke {args.role}")
    lake = Lake(spark, args)
    try:
        if args.role == "scenarios":
            for name in args.scenarios.split(","):
                for kind in KINDS:
                    run_one(lake, name, kind, SCENARIOS[name])
        elif args.role == "sources":
            run_one(lake, "sources", args.session_kind, sources)
        elif args.role == "apps-setup":
            for kind in FILEIO:
                run_one(lake, "apps-setup", kind, apps_setup)
        elif args.role == "apps-writer":
            for kind in FILEIO:
                run_one(lake, f"apps-writer{args.writer}", kind, apps_writer)
        elif args.role == "apps-check":
            for kind in FILEIO:
                run_one(lake, "apps", kind, apps_check)
        elif args.role == "cleanup":
            lake.io.deletePrefix(args.base)
            print(f"[smoke] deleted {args.base}", flush=True)
    finally:
        lake.close()
        spark.stop()


if __name__ == "__main__":
    main()
