#!/usr/bin/env bash
# Runs the multi-writer contention driver (org.apache.iceberg.io.contention.ContentionBench) over
# configuration files, writing each run under bench/results/<label>-<hash>/<UTC start>-r<repetition>/.
#
#   bench/run.sh [--heap 4g] [--out DIR] [--dry-run] [--shard I/N] bench/configs/<campaign>.json...
#   bench/run.sh --main IngestBench bench/configs/i<n>-*.json...   the ingest benchmark instead
#   bench/run.sh --build-only        builds and snapshots, and prints the snapshot's directory
#
# It builds once, snapshots the compiled classes under bench/results/builds/ (so a rebuild during a
# campaign changes nothing it runs), and records the commit (and whether the tree was dirty) in
# each run's manifest. Results are read by labbook (lab/).
#
# Each manifest also carries labbook's provenance block (`labbook`: ContentionBench.labbook), whose
# machine record and interference samples (each run's interference.jsonl) come from labbook's
# probe, envprobe.py: LAB_ENVPROBE as set, else the probe of the labbook that LAB_BIN (else the
# `lab` on the PATH) runs, e.g. LAB_BIN=~/work/labbook-provenance/.venv/bin/lab. Without one the
# runs go on, their block naming the host alone. LAB_CAMPAIGN, LAB_OPERATOR and LAB_SESSION, when
# set, name the run's campaign and who launched it.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
heap=4g
out="$here/results"
args=()
build_only=false
main=ContentionBench
while [ $# -gt 0 ]; do
  case "$1" in
    --heap) heap="$2"; shift 2 ;;
    --out) mkdir -p "$2"; out=$(cd "$2" && pwd); shift 2 ;;
    --dry-run) args+=(--dry-run); shift ;;
    --shard) args+=(--shard "$2"); shift 2 ;;
    --build-only) build_only=true; shift ;;
    --main) main="$2"; shift 2 ;;
    *) args+=("$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"); shift ;;
  esac
done

cd "$root"
git_sha=$(git rev-parse HEAD)
dirty=false
[ -n "$(git status --porcelain -- . ':!bench/results' ':!lab')" ] && dirty=true
stamp=$(date -u +%Y%m%dT%H%M%SZ)
suffix=""
[ "$dirty" = true ] && suffix=-dirty
build="$out/builds/$stamp-${git_sha:0:12}$suffix"
mkdir -p "$build/deps"

MAVEN_OPTS=${MAVEN_OPTS:--Xmx768m} mvn -q -o test-compile dependency:build-classpath \
  -pl iceberg-fileio-catalog -am -Dmdep.includeScope=test -Dmdep.outputFile="$build/classpath.txt"
cp -r iceberg-fileio-catalog/target/classes "$build/classes"
cp -r iceberg-fileio-catalog/target/test-classes "$build/test-classes"
# reactor modules on the classpath are their target directories: snapshot those too
cp_snap=""
IFS=: read -ra entries < "$build/classpath.txt" || true
for e in "${entries[@]}"; do
  case "$e" in
    "$root"/*/target/*)
      dest="$build/deps/$(echo "${e#"$root"/}" | tr / _)"
      [ -e "$dest" ] || cp -r "$e" "$dest"
      cp_snap="$cp_snap:$dest" ;;
    *) cp_snap="$cp_snap:$e" ;;
  esac
done
echo "build: $build ($git_sha dirty=$dirty)"
printf '%s\n' "${cp_snap#:}" > "$build/classpath.snapshot"
printf 'FILEIO_GIT=%s\nFILEIO_DIRTY=%s\n' "$git_sha" "$dirty" > "$build/provenance.env"
if [ "$build_only" = true ]; then
  echo "$build"
  exit 0
fi

export FILEIO_GIT="$git_sha" FILEIO_DIRTY="$dirty"
# labbook's probe, for the manifests' labbook block: LAB_ENVPROBE, else the one of LAB_BIN's labbook
# (else the PATH's lab's), found by the interpreter its script names
if [ -z "${LAB_ENVPROBE:-}" ]; then
  lab=${LAB_BIN:-$(command -v lab || true)}
  if [ -n "$lab" ] && [ -f "$lab" ]; then
    interpreter=$(head -1 "$lab" | sed -n 's/^#! *//p')
    # shellcheck disable=SC2086 # an interpreter line may hold its arguments (/usr/bin/env python3)
    LAB_ENVPROBE=$($interpreter -c 'import labbook.envprobe as e; print(e.__file__)' 2> /dev/null \
      || true)
  fi
fi
if [ -n "${LAB_ENVPROBE:-}" ]; then
  export LAB_ENVPROBE
else
  echo "run.sh: no labbook probe (LAB_ENVPROBE, or LAB_BIN's labbook): each manifest's labbook" \
    "block names the host alone, and no run samples the host's load" >&2
fi
exec java -Xmx"$heap" -XX:+UseG1GC \
  -Diceberg.worker.num-threads=256 \
  -Dorg.slf4j.simpleLogger.defaultLogLevel=error \
  -cp "$build/test-classes:$build/classes$cp_snap" \
  "org.apache.iceberg.io.contention.$main" --out "$out" "${args[@]}"
