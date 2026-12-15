#!/bin/bash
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
# The Spark smoke test on real cloud (docs/ENGINE_INTEGRATION.md, "Spark on real cloud").
#
# Usage: run.sh <outdir> [store ...]      stores: s3-express s3-standard gcs adls (default: all)
#
# For each store, one after another: smoke.py's scenarios in local-cluster[2,1,2048] (two executor
# JVMs), two applications writing at once, on GCS the Hadoop sources, then a report against the
# reference catalog and a cleanup of what the run wrote. Results: <outdir>/<store>/summary.txt
# (a store's directory is started afresh).
#
# Needs a Spark 4.2 distribution (SPARK_HOME), the fork's runtime and bundles in a local Maven
# repository (FORK_REPO: default the newest fork publish, ~/.m2/fork/LATEST, else ~/.m2), and, for
# GCS, Google's Hadoop connector (GCS_CONNECTOR). SCENARIOS (smoke.py's, comma-separated) and
# PHASES (of: scenarios apps sources; default all) narrow a run; KEEP=1 skips the cleanup;
# MANIFEST_CONTENT=1 has the inline-list catalog hold its manifests' content. Builds the catalog's
# runtime jar from this checkout first (SKIP_BUILD=1 to use the one in target/). Credentials are
# read from ~/work/.cloud into each run's environment and never printed; smoke.py takes the ADLS
# SAS from the environment.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
OUT=$(mkdir -p "$1" && cd "$1" && pwd); shift
STORES=${*:-s3-express s3-standard gcs adls}
DIST=${DIST:-$HOME/work/catalog/cloud-runs/dist}
SPARK_HOME=${SPARK_HOME:-$DIST/spark-4.2.0-bin-hadoop3}
GCS_CONNECTOR=${GCS_CONNECTOR:-$DIST/gcs-connector-3.1.23-shaded.jar}
CLOUD=${CLOUD:-$HOME/work/.cloud}
V=1.12.0-atomicio-SNAPSHOT
FORK_REPO=${FORK_REPO:-$(cat "$HOME/.m2/fork/LATEST" 2>/dev/null || echo "$HOME/.m2/repository")}
M2=$FORK_REPO/org/apache/iceberg
RUNTIME=$M2/iceberg-spark-runtime-4.2_2.13/$V/iceberg-spark-runtime-4.2_2.13-$V.jar
CATALOG=$ROOT/iceberg-fileio-catalog-runtime/target/iceberg-fileio-catalog-runtime-$V.jar
SQLITE=$HOME/.m2/repository/org/xerial/sqlite-jdbc/3.45.3.0/sqlite-jdbc-3.45.3.0.jar
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM

if [ "${SKIP_BUILD:-0}" != 1 ]; then
  (cd "$ROOT" && MAVEN_OPTS=-Xmx1g mvn -o -q package -pl iceberg-fileio-catalog-runtime -am \
    -DskipTests -DskipEngineIT) || { echo "building the runtime jar failed"; exit 1; }
fi
for f in "$SPARK_HOME/bin/spark-submit" "$RUNTIME" "$CATALOG" "$SQLITE"; do
  [ -e "$f" ] || { echo "missing $f"; exit 1; }
done

phase() { [[ " ${PHASES:-scenarios apps sources} " == *" $1 "* ]]; }
bundle() { echo "$M2/iceberg-$1-bundle/$V/iceberg-$1-bundle-$V.jar"; }

# spark-submit <master> <smoke.py args...>, with this store's jars and confs ($JARS, $CONFS)
submit() {
  local master=$1; shift
  # the SQLite driver goes on the driver's own class path: DriverManager finds drivers there
  SPARK_LOCAL_IP=127.0.0.1 timeout 5400 "$SPARK_HOME/bin/spark-submit" --master "$master" \
    --driver-memory 2g --conf spark.executor.memory=1536m \
    --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=$HERE/log4j2.properties" \
    --conf "spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=$HERE/log4j2.properties" \
    --jars "$JARS" --driver-class-path "$SQLITE" "${CONFS[@]}" \
    "$HERE/smoke.py" --out "$O" --base "$BASE" --io-impl "$IO" "${PROPS[@]}" "${CONTENT[@]}" "$@"
}
CONTENT=(); [ "${MANIFEST_CONTENT:-0}" = 1 ] && CONTENT=(--manifest-content)

run_store() {
  local store=$1
  O=$OUT/$store
  rm -rf "$O" && mkdir -p "$O"  # afresh: the reference's SQLite database names this run's tables
  CONFS=(); PROPS=()
  case $store in
    s3-express|s3-standard)
      eval "$(python3 -I - "$CLOUD" <<'PY'
import configparser, os, shlex, sys
c = configparser.ConfigParser(); c.read(os.path.join(sys.argv[1], 'aws', 'credentials'))
d = c['default']
print('export AWS_ACCESS_KEY_ID=' + shlex.quote(d['aws_access_key_id']))
print('export AWS_SECRET_ACCESS_KEY=' + shlex.quote(d['aws_secret_access_key']))
if 'aws_session_token' in d: print('export AWS_SESSION_TOKEN=' + shlex.quote(d['aws_session_token']))
PY
)"
      export AWS_REGION=us-west-2
      local bucket=lst-pbafvfgrapl
      [ "$store" = s3-express ] && bucket=lst-pbafvfgrapl--usw2-az3--x-s3
      IO=org.apache.iceberg.aws.s3.S3FileIO
      BASE=s3://$bucket/spark-smoke/$RUN_ID
      JARS=$RUNTIME,$(bundle aws),$CATALOG
      ;;
    gcs)
      export GOOGLE_APPLICATION_CREDENTIALS=$(ls "$CLOUD"/gcp/lst-consistency-*.json | head -1)
      IO=org.apache.iceberg.gcp.gcs.GCSFileIO
      BASE=gs://lst-consistency/spark-smoke/$RUN_ID
      JARS=$RUNTIME,$(bundle gcp),$CATALOG,$GCS_CONNECTOR
      CONFS=(--conf spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem
             --conf spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS
             --conf spark.hadoop.fs.gs.auth.type=APPLICATION_DEFAULT
             # the connector's vectored reads call a Hadoop method that Hadoop 3.5 (Spark 4.2's)
             # changed (VectoredReadUtils.validateRangeRequest), so Parquet reads it unvectored
             --conf spark.hadoop.parquet.hadoop.vectored.io.enabled=false)
      ;;
    adls)
      eval "$(python3 -I - "$CLOUD" <<'PY'
import glob, json, os, shlex, sys
d = json.load(open(max(glob.glob(os.path.join(sys.argv[1], 'azure', 'lstnsgym-*.json')), key=os.path.getmtime)))
print('export AZURE_STORAGE_ACCOUNT=' + shlex.quote(d['account']))
print('export AZURE_TEST_CONTAINER=' + shlex.quote(d['container']))
print('export AZURE_STORAGE_SAS_TOKEN=' + shlex.quote('?' + d['sasToken'].lstrip('?')))
PY
)"
      IO=org.apache.iceberg.azure.adlsv2.ADLSFileIO
      BASE=abfss://$AZURE_TEST_CONTAINER@$AZURE_STORAGE_ACCOUNT.dfs.core.windows.net/spark-smoke/$RUN_ID
      JARS=$RUNTIME,$(bundle azure),$CATALOG
      PROPS=(--secret-env "adls.sas-token.$AZURE_STORAGE_ACCOUNT.dfs.core.windows.net=AZURE_STORAGE_SAS_TOKEN")
      ;;
    *) echo "unknown store $store"; return 1 ;;
  esac
  echo "== $store $(date -Is) base $BASE"
  if phase scenarios; then
    local only=(); [ -n "${SCENARIOS:-}" ] && only=(--scenarios "$SCENARIOS")
    submit 'local-cluster[2,1,2048]' --role scenarios "${only[@]}" > "$O/scenarios.log" 2>&1
  fi
  if phase apps; then
    submit 'local[2]' --role apps-setup > "$O/apps-setup.log" 2>&1
    submit 'local[2]' --role apps-writer --writer 0 > "$O/apps-writer0.log" 2>&1 &
    submit 'local[2]' --role apps-writer --writer 1 > "$O/apps-writer1.log" 2>&1 &
    wait
    submit 'local[2]' --role apps-check > "$O/apps-check.log" 2>&1
  fi
  if [ "$store" = gcs ] && phase sources; then
    for kind in ref pointer inline lists; do
      submit 'local-cluster[2,1,2048]' --role sources --session-kind $kind > "$O/sources-$kind.log" 2>&1
    done
  fi
  python3 "$HERE/smoke.py" --role report --out "$O" > /dev/null
  local verdict=$?
  [ "${KEEP:-0}" = 1 ] || submit 'local[1]' --role cleanup > "$O/cleanup.log" 2>&1
  echo "== $store exit=$verdict $(date -Is)"
  cat "$O/summary.txt"
  return $verdict
}

status=0
for store in $STORES; do
  (run_store "$store") || status=1
done
echo "done $(date -Is) status=$status" | tee "$OUT/DONE"
exit $status
