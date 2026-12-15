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
# Flink on real cloud (docs/ENGINE_INTEGRATION.md, "Flink on real cloud").
#
# Usage: run.sh <outdir> [store ...]      stores: s3-express s3-standard gcs adls (default: all)
#
# For each store, one after another: the module's scenarios on a cluster of processes (a JobManager
# and two TaskManagers, FlinkProcesses), the FileIOCatalogs keeping their files on the store under a
# prefix of the run's own (ProcessStore), the reference its files on local disk; then
# ProcessStore's main deletes the prefix, on the class path the run recorded (KEEP=1 keeps it). Results: <outdir>/<store>/summary.txt,
# beside Maven's log, the failsafe reports and the cluster's logs (a store's directory is started
# afresh). ITS (comma-separated classes) narrows a run.
#
# Runs Maven offline in this checkout, on the fork publish its .mvn/maven.config names
# (bin/m2-worktree). Credentials are read from ~/work/.cloud into each run's environment, which the
# cluster's processes inherit, and never printed; what a run leaves is copied with the signature of
# any SAS redacted (the ADLS catalogs' properties carry one).
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
MODULE=$(cd "$HERE/.." && pwd)
ROOT=$(cd "$MODULE/.." && pwd)
OUT=$(mkdir -p "$1" && cd "$1" && pwd); shift
STORES=${*:-s3-express s3-standard gcs adls}
CLOUD=${CLOUD:-$HOME/work/.cloud}
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM
# the module's scenarios by class, which also keeps out the ITs of the modules -am builds
ITS=${ITS:-$(cd "$MODULE/src/test/java/org/apache/iceberg/io/flink" && ls ./*IT.java \
  | sed 's|^\./||; s|\.java$||' | paste -sd, -)}
redact() { sed -E "s/(sig=)[^&\"' <]+/\\1REDACTED/g"; }
run_store() {
  local store=$1 base
  local O=$OUT/$store
  rm -rf "$O" && mkdir -p "$O"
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
      base=s3://$bucket/flink-cloud/$RUN_ID
      ;;
    gcs)
      export GOOGLE_APPLICATION_CREDENTIALS
      GOOGLE_APPLICATION_CREDENTIALS=$(ls "$CLOUD"/gcp/lst-consistency-*.json | head -1)
      base=gs://lst-consistency/flink-cloud/$RUN_ID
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
      base=abfss://$AZURE_TEST_CONTAINER@$AZURE_STORAGE_ACCOUNT.dfs.core.windows.net/flink-cloud/$RUN_ID
      ;;
    *) echo "unknown store $store"; return 1 ;;
  esac
  echo "== $store $(date -Is) base $base"
  (cd "$ROOT" && MAVEN_OPTS=-Xmx1g timeout 5400 mvn -B -o verify -pl iceberg-fileio-flink-it -am \
    -Dtest=NONE -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false \
    -DargLine=-Xmx1536m -DskipMiniClusterIT "-Dit.test=$ITS" \
    "-Dflink.it.store=$store" "-Dflink.it.store.base=$base") 2>&1 \
    | redact > "$O/mvn.log"
  local verdict=${PIPESTATUS[0]}
  local target=$MODULE/target
  mkdir -p "$O/failsafe-reports" "$O/cluster"
  for f in "$target"/failsafe-reports-processes/*; do
    [ -f "$f" ] && redact < "$f" > "$O/failsafe-reports/$(basename "$f")"
  done
  for f in "$target"/flink-it-processes/cluster/*.log "$target"/flink-it-processes/cluster/*.out; do
    [ -f "$f" ] && redact < "$f" > "$O/cluster/$(basename "$f")"
  done
  {
    echo "store $store, base $base, exit $verdict"
    grep -E "Tests run:.*in org\.apache\.iceberg\.io\.flink|<<< (FAILURE|ERROR)|BUILD (SUCCESS|FAILURE)" \
      "$O/mvn.log" | sed 's/^\[[A-Z]*\] //'
    local classpath=$target/flink-it-processes/store-classpath.txt
    if [ "${KEEP:-0}" = 1 ]; then
      echo "kept $base"
    elif [ -f "$classpath" ]; then
      timeout 1800 "${JAVA_HOME:+$JAVA_HOME/bin/}java" -Xmx512m -cp "$(cat "$classpath")" \
        "-Dflink.it.store=$store" "-Dflink.it.store.base=$base" \
        org.apache.iceberg.io.flink.ProcessStore cleanup 2>&1 | redact > "$O/cleanup.log"
      grep -E "^deleted " "$O/cleanup.log" || echo "cleanup failed (cleanup.log): $base may hold files"
    else
      echo "no test used $base"
    fi
  } > "$O/summary.txt"
  echo "== $store exit=$verdict $(date -Is)"
  cat "$O/summary.txt"
  return "$verdict"
}
status=0
for store in $STORES; do
  (run_store "$store") || status=1
done
echo "done $(date -Is) status=$status" | tee "$OUT/DONE"
