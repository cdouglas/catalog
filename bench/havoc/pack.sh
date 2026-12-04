#!/usr/bin/env bash
# Packs the contention driver for another host (havoc): a build of this tree, its jars, the
# campaign configurations, a JRE image's context and the host-side run.sh, in
# bench/build/bench-<UTC stamp>.tar. On the host: tar xf, ./run.sh build, ./run.sh campaign ...
# (README.md).
#
# ROOT=<checkout> packs a build of another checkout (a git worktree of an earlier commit, to run
# builds side by side), with this tree's harness and configurations; the tar is
# bench-<stamp>-<commit>.tar in this tree's bench/build.
#
# LABBOOK (default ~/work/labbook-provenance) names the labbook checkout whose probe, envprobe.py,
# the image carries: inside the container it describes the machine for each manifest's labbook
# block and samples the host's load into each run's interference.jsonl. Its commit, whether its
# tree was dirty and the probe's digest are in provenance.env, with the package's name.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
self=$(cd "$here/../.." && pwd)
root=$(cd "${ROOT:-$self}" && pwd)
LABBOOK=${LABBOOK:-$HOME/work/labbook-provenance}
probe=$LABBOOK/src/labbook/envprobe.py
[ -f "$probe" ] || { echo "pack.sh: no labbook probe at $probe (LABBOOK: a labbook checkout)" >&2; exit 2; }
# BUILD: a snapshot bench/run.sh already built (e.g. while a suite runs in the tree)
build=${BUILD:-$("$root/bench/run.sh" --build-only | tail -1)}
stamp=$(date -u +%Y%m%dT%H%M%SZ)-$(git -C "$root" rev-parse --short=9 HEAD)
pack="$self/bench/build/bench-$stamp"
mkdir -p "$pack/ctx/app/lib" "$pack/ctx/app/labbook" "$pack/configs"
cp -r "$build/classes" "$pack/ctx/app/classes"
cp -r "$build/test-classes" "$pack/ctx/app/test-classes"
cp "$build/provenance.env" "$pack/ctx/app/"
cp "$probe" "$pack/ctx/app/labbook/envprobe.py"
dirty() { [[ -n "$(git -C "$1" status --porcelain --untracked-files=no)" ]] && echo true || echo false; }
cat >> "$pack/ctx/app/provenance.env" <<EOF
PACKAGE=bench-$stamp
LABBOOK_GIT=$(git -C "$LABBOOK" rev-parse --short=12 HEAD)
LABBOOK_DIRTY=$(dirty "$LABBOOK")
LABBOOK_ENVPROBE_SHA256=$(sha256sum "$probe" | cut -d' ' -f1)
EOF
cp_rel="/app/test-classes:/app/classes"
IFS=: read -ra entries < "$build/classpath.snapshot" || true
n=0
for e in "${entries[@]}"; do
  [ -n "$e" ] || continue
  n=$((n + 1))
  name=$(printf '%03d-%s' "$n" "$(basename "$e")")
  cp -r "$e" "$pack/ctx/app/lib/$name"
  cp_rel="$cp_rel:/app/lib/$name"
done
printf '%s\n' "$cp_rel" > "$pack/ctx/app/classpath"
cp "$here/Dockerfile" "$here/bench-entry" "$pack/ctx/"
cp "$here/run.sh" "$here/README.md" "$pack/"
cp "$self"/bench/configs/*.json "$pack/configs/"
tar -C "$self/bench/build" -cf "$pack.tar" "bench-$stamp"
du -sh "$pack.tar"
echo "packed $pack.tar ($(tr '\n' ' ' < "$pack/ctx/app/provenance.env"))"
