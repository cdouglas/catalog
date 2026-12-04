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
# LABBOOK (default ~/work/labbook) names the labbook checkout the image carries, as it is checked
# out: its probe, envprobe.py, which inside the container describes the machine for each manifest's
# labbook block and samples the host's load into each run's interference.jsonl; and its CLI, lab
# (lab run, lab manifest check), installed from a wheel of the checkout with the wheels of what the
# CLI imports at its start, pinned as the checkout's uv.lock pins them, for linux x86_64 and the
# Python versions LAB_PY names (default 3.14, the default base's python3: eclipse-temurin:17-jre is
# Ubuntu 26.04; "3.12" for havoc's ce-fuzz:latest, Ubuntu 24.04; "3.14 3.12" for both). Making the
# wheels needs pip, uv and the network. The checkout's commit, whether its tree was dirty, and the
# probe's and the wheel's digests are in provenance.env, with the package's name.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
self=$(cd "$here/../.." && pwd)
root=$(cd "${ROOT:-$self}" && pwd)
LABBOOK=${LABBOOK:-$HOME/work/labbook}
LAB_PY=${LAB_PY:-3.14}
probe=$LABBOOK/src/labbook/envprobe.py
[ -f "$probe" ] || { echo "pack.sh: no labbook probe at $probe (LABBOOK: a labbook checkout)" >&2; exit 2; }
command -v uv > /dev/null || { echo "pack.sh: no uv, which reads labbook's uv.lock" >&2; exit 2; }
# BUILD: a snapshot bench/run.sh already built (e.g. while a suite runs in the tree)
build=${BUILD:-$("$root/bench/run.sh" --build-only | tail -1)}
stamp=$(date -u +%Y%m%dT%H%M%SZ)-$(git -C "$root" rev-parse --short=9 HEAD)
pack="$self/bench/build/bench-$stamp"
mkdir -p "$pack/ctx/app/lib" "$pack/ctx/app/labbook" "$pack/ctx/wheels" "$pack/configs"
cp -r "$build/classes" "$pack/ctx/app/classes"
cp -r "$build/test-classes" "$pack/ctx/app/test-classes"
cp "$build/provenance.env" "$pack/ctx/app/"
cp "$probe" "$pack/ctx/app/labbook/envprobe.py"
# A checkout of the build's commit at /app/src/fileio, for a run that names its code by a checkout
# (lab run's --repo; run.sh u1): shallow, with the build's diff applied where the build was dirty
# (in bench/run.sh's paths), so that its commit and dirty flag are the build's. A build dirty only
# by untracked files reads clean there, and run.sh u1 refuses it.
(
  . "$build/provenance.env"
  co="$pack/ctx/app/src/fileio"
  git init -q "$co"
  git -C "$co" fetch -q --depth 1 "file://$root" "$FILEIO_GIT"
  if branch=$(git -C "$root" symbolic-ref -q --short HEAD); then
    git -C "$co" checkout -q -b "$branch" FETCH_HEAD
  else
    git -C "$co" checkout -q --detach FETCH_HEAD
  fi
  if [ "$FILEIO_DIRTY" = true ]; then
    git -C "$root" diff --binary --src-prefix=a/ --dst-prefix=b/ "$FILEIO_GIT" -- . \
      ':!bench/results' ':!lab' > "$co.diff"
    [ ! -s "$co.diff" ] || git -C "$co" apply "$co.diff"
    rm "$co.diff"
    if [ -z "$(git -C "$co" status --porcelain --untracked-files=no)" ]; then
      echo "pack.sh: the build is dirty by untracked files alone: its checkout reads clean," \
        "and run.sh u1 refuses the package" >&2
    fi
  fi
)
dirty() { [[ -n "$(git -C "$1" status --porcelain --untracked-files=no)" ]] && echo true || echo false; }
# labbook's CLI: a wheel of the checkout, built from a copy of its tree (nothing is written into
# the checkout), and the wheels of what the CLI imports at its start (lab run and lab manifest
# check need no more), at the versions labbook's uv.lock pins. The image installs them in a stage
# of its own, into a virtual environment it copies (Dockerfile).
wheels="$pack/ctx/wheels"
src=$(mktemp -d -p "$self/bench/build")
tar -C "$LABBOOK" --exclude=./.venv --exclude=./.git --exclude=__pycache__ -cf - . \
  | tar -C "$src" -xf -
python3 -m pip wheel -q --disable-pip-version-check --no-deps -w "$wheels" "$src"
rm -rf "$src"
uv export --project "$LABBOOK" --frozen --no-hashes --no-dev --no-emit-project --no-header \
  --no-annotate > "$wheels/constraints.txt"
printf '%s\n' duckdb pandas pyarrow requests altair vl-convert-python tomlkit click jsonschema \
  tabulate > "$wheels/requirements.txt"
for py in $LAB_PY; do
  python3 -m pip download -q --disable-pip-version-check --only-binary=:all: --implementation cp \
    --python-version "$py" --platform manylinux_2_28_x86_64 --platform manylinux_2_27_x86_64 \
    --platform manylinux_2_24_x86_64 --platform manylinux_2_17_x86_64 \
    --platform manylinux2014_x86_64 -c "$wheels/constraints.txt" -r "$wheels/requirements.txt" \
    -d "$wheels"
done
wheel=$(cd "$wheels" && ls labbook-*.whl)
cat >> "$pack/ctx/app/provenance.env" <<EOF
PACKAGE=bench-$stamp
LABBOOK_GIT=$(git -C "$LABBOOK" rev-parse --short=12 HEAD)
LABBOOK_DIRTY=$(dirty "$LABBOOK")
LABBOOK_ENVPROBE_SHA256=$(sha256sum "$probe" | cut -d' ' -f1)
LABBOOK_WHEEL=$wheel
LABBOOK_WHEEL_SHA256=$(sha256sum "$wheels/$wheel" | cut -d' ' -f1)
LAB_PY="$LAB_PY"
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
cp "$here/Dockerfile" "$here/bench-entry" "$here/u1" "$pack/ctx/"
cp "$here/run.sh" "$here/README.md" "$pack/"
cp "$self"/bench/configs/*.json "$pack/configs/"
tar -C "$self/bench/build" -cf "$pack.tar" "bench-$stamp"
du -sh "$pack.tar"
echo "packed $pack.tar ($(tr '\n' ' ' < "$pack/ctx/app/provenance.env"))"
