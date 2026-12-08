#!/bin/bash
# Runs contention-driver campaigns on a host with Docker (rootless is fine). See README.md.
#
#   run.sh build                          build the image from ./ctx on BASE (pulls it if absent)
#   run.sh campaign <name> <configs...>   run configs/<file>s as JOBS shards, detached
#   run.sh ingest <name> <configs...>     the ingest benchmark on configs/<file>s, one container
#                                         (CPUS 16, HEAP 6g, MEM 12g unless set: a capture's 16
#                                         writers)
#   run.sh jmh <name> <campaign...> -- <JMH args...>
#                                         IngestFoldBench.fold over every log the campaigns
#                                         captured ($OUT/<campaign>/captures), and the JMH args
#                                         (results: JSON in $OUT/<name>/)
#   run.sh u1 [tables...]                 paper u1, one container, detached: per table count
#                                         (default 100 1000 10000), in turn, a capture of
#                                         CONFIG's run (default u1-capture-w4.json), its check, and
#                                         ReplayBench's stage benchmarks on it as a lab run
#                                         (results: $OUT/u1/; README.md); again, it goes on where
#                                         it stopped
#   run.sh status [name]                  each shard's container, and the runs finished
#   run.sh mem                            each shard's memory and CPU, and the host's
#   run.sh logs <name> <shard>            follow a shard's container
#   run.sh stop <name>                    stop a campaign's shards (their results stay in $OUT)
#
# Env: OUT (default ./out; a campaign's runs go to $OUT/<name>/), IMAGE (default ce-bench:latest;
# one image per build lets builds run side by side), BASE (the image built on, any with Java 17;
# default eclipse-temurin:17-jre, or one the host has), JOBS (shards at once, default 8), HEAP
# (each JVM's heap, default 3g), MEM (each container's hard memory limit, default HEAP + 2g;
# ingest: HEAP + 6g, as an 8g limit killed h1's i8 ingest at a 6g heap; jmh: HEAP + 8g, for the 6g
# fork), CPUS (each container's CPUs, default 4). LAB_OPERATOR and LAB_SESSION, when set, pass to
# the containers for each manifest's labbook block, beside what run.sh passes itself: the host's
# name, the image's id, whether the host's clock is synchronized, the host's os-release and the
# campaign's name.
# u1: CAMPAIGN (default u1: the campaign, $OUT/<campaign>/ and the container ce-bench-<campaign>-0),
# SITE (default aws: in each capture's directory name, apart from another host's capture of the
# same configuration), HEAP (the capture's, default 10g), JMH_HEAP (each JMH fork's, default 12g),
# MEM (default the larger heap + 8g), CPUS (default 16: a c7a.4xlarge's), JMH_ARGS (JMH arguments
# after the benchmark's own, e.g. "-f 1 -wi 1 -i 1 -w 1s -r 1s" for a functional check), CONFIG (a
# file of configs/, default u1-capture-w4.json: the capture's configuration; the paper's u1 runs
# u1-capture-w4.json, manifest-window, as campaign u1mw, and u1-capture-w4-pv.json,
# partition-vector, as campaign u1pv).
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
OUT=${OUT:-$HERE/out}
IMAGE=${IMAGE:-ce-bench:latest}
BASE=${BASE:-eclipse-temurin:17-jre}
JOBS=${JOBS:-8}
usage() { awk 'NR > 1 && !/^#/ { exit } NR > 1 { sub(/^# ?/, ""); print }' "$0"; exit 2; }
gigabytes() {
  case $1 in
    *[gG]) echo "${1%[gG]}" ;;
    *[mM]) echo $(( (${1%[mM]} + 1023) / 1024 )) ;;
    *) echo "run.sh: cannot read the size $1" >&2; exit 2 ;;
  esac
}
warn_linger() {
  if loginctl show-user "$USER" -p Linger 2>/dev/null | grep -q 'Linger=no'; then
    echo "run.sh: $USER does not linger: a rootless Docker daemon stops at logout unless you" \
      "run 'loginctl enable-linger'" >&2
  fi
}
check_limit() {
  # a container that has already ended (u1 with nothing left to do) has no limit to read
  [ "$(docker inspect -f '{{.State.Running}}' "$1" 2> /dev/null)" = true ] || return 0
  held=$(docker exec "$1" cat /sys/fs/cgroup/memory.max 2>/dev/null || true)
  if [ -z "$held" ] || [ "$held" = max ]; then
    echo "run.sh: WARNING: the containers have no memory limit (${held:-unreadable}): rootless" \
      "Docker needs the memory controller delegated to the user's cgroup" >&2
  fi
}
# One container, detached, with a hard limit: run_one <container> <name> <env...> -- <args...>.
# Its volumes are MOUNTS (docker run's -v arguments) when set, else the campaign's $OUT/<name> at
# /out, every campaign's under /results (read-only) and the configurations at /configs.
MOUNTS=()
run_one() {
  container=$1; name=$2; shift 2
  envs=()
  while [ "$1" != -- ]; do envs+=(-e "$1"); shift; done
  shift
  mkdir -p "$OUT/$name"
  # labbook's block (the image's probe runs in the container): what the container cannot see of
  # its host (its name, the image, whether its clock is synchronized, its OS), the campaign, and
  # who launched it (LAB_OPERATOR, LAB_SESSION, when set here)
  local synced var volumes
  volumes=(-v "$OUT/$name:/out" -v "$OUT:/results:ro" -v "$HERE/configs:/configs:ro")
  [ ${#MOUNTS[@]} -eq 0 ] || volumes=("${MOUNTS[@]}")
  envs+=(-e "LAB_HOST=$(hostname)" -e "LAB_CAMPAIGN=$name"
    -e "LAB_IMAGE=$(docker image inspect -f '{{.Id}}' "$IMAGE" 2> /dev/null || true)")
  synced=$(timedatectl show -p NTPSynchronized --value 2> /dev/null || true)
  [ -z "$synced" ] || envs+=(-e "LAB_CLOCK_SYNCED=$synced")
  for var in LAB_OPERATOR LAB_SESSION; do
    [ -z "${!var:-}" ] || envs+=(-e "$var=${!var}")
  done
  # A hard limit without swap and the highest OOM score: on a shared host the kernel kills a
  # JVM of this campaign, and only of it, should it outgrow its limit or the host run short.
  docker run -d --init --name "$container" \
    --memory "$MEM" --memory-swap "$MEM" --oom-score-adj 1000 --cpus "$CPUS" \
    "${volumes[@]}" -v /etc/os-release:/run/host/os-release:ro \
    -e HEAP="$HEAP" -e CPUS="$CPUS" "${envs[@]}" "$IMAGE" "$@" > /dev/null
}

cmd=${1:-}; shift || true
case $cmd in
  ingest) HEAP=${HEAP:-6g}; CPUS=${CPUS:-16}; MEM=${MEM:-$(( $(gigabytes "$HEAP") + 6 ))g} ;;
  jmh) HEAP=${HEAP:-1g}; CPUS=${CPUS:-4}; MEM=${MEM:-$(( $(gigabytes "$HEAP") + 8 ))g} ;;
  u1)
    # the capture's heap, and each JMH fork's beside the 1g runner; the limit is the larger + 8g
    HEAP=${HEAP:-10g}; JMH_HEAP=${JMH_HEAP:-12g}; CPUS=${CPUS:-16}
    capture_gb=$(gigabytes "$HEAP"); fork_gb=$(gigabytes "$JMH_HEAP")
    MEM=${MEM:-$(( (capture_gb > fork_gb ? capture_gb : fork_gb) + 8 ))g} ;;
  *) HEAP=${HEAP:-3g}; CPUS=${CPUS:-4} ;;
esac
MEM=${MEM:-$(( $(gigabytes "$HEAP") + 2 ))g}
case $cmd in
  build)
    docker build --build-arg BASE="$BASE" -t "$IMAGE" "$HERE/ctx" ;;
  campaign)
    [ $# -ge 2 ] || usage
    name=$1; shift
    files=()
    for f in "$@"; do
      [ -f "$HERE/configs/$(basename "$f")" ] || { echo "run.sh: no configs/$(basename "$f")" >&2; exit 2; }
      files+=("/configs/$(basename "$f")")
    done
    warn_linger
    for ((i = 0; i < JOBS; i++)); do
      run_one "ce-bench-$name-$i" "$name" -- "$i/$JOBS" "${files[@]}"
    done
    check_limit "ce-bench-$name-0"
    echo "started $JOBS shards of $name (memory $MEM, $CPUS CPUs each): run.sh status $name" ;;
  ingest)
    [ $# -ge 2 ] || usage
    name=$1; shift
    files=()
    for f in "$@"; do
      [ -f "$HERE/configs/$(basename "$f")" ] || { echo "run.sh: no configs/$(basename "$f")" >&2; exit 2; }
      files+=("/configs/$(basename "$f")")
    done
    warn_linger
    run_one "ce-bench-$name-0" "$name" MAIN=IngestBench -- "${files[@]}"
    check_limit "ce-bench-$name-0"
    echo "started $name (memory $MEM, $CPUS CPUs): run.sh logs $name 0" ;;
  jmh)
    [ $# -ge 2 ] || usage
    name=$1; shift
    logs=()
    while [ $# -gt 0 ] && [ "$1" != -- ]; do
      for log in "$OUT/$1"/captures/*/log.bin "$OUT/$1"/traces/*/log.bin; do
        [ -f "$log" ] && logs+=("/results/${log#"$OUT"/}")
      done
      shift
    done
    [ "${1:-}" = -- ] && shift
    [ ${#logs[@]} -gt 0 ] || { echo "run.sh: no captures or traces under those campaigns" >&2; exit 2; }
    joined=$(IFS=,; echo "${logs[*]}")
    run_one "ce-bench-$name-0" "$name" MAIN=jmh -- \
      IngestFoldBench.fold -p log="$joined" -rf json -rff "/out/$name.json" "$@"
    check_limit "ce-bench-$name-0"
    echo "started $name over ${#logs[@]} captures (memory $MEM, $CPUS CPUs): run.sh logs $name 0" ;;
  u1)
    name=${CAMPAIGN:-u1}
    container=ce-bench-$name-0
    for t in "$@"; do [[ $t =~ ^[0-9]+$ ]] || usage; done
    config=${CONFIG:-u1-capture-w4.json}
    [ -f "$HERE/configs/$config" ] || { echo "run.sh: no configs/$config" >&2; exit 2; }
    if [ -n "$(docker ps -q --filter "name=^$container\$")" ]; then
      echo "run.sh: $container is running: run.sh logs $name 0, or run.sh stop $name" >&2
      exit 2
    fi
    # a container that ended (done, failed or stopped): its results stay, and u1 goes on from them
    docker rm "$container" > /dev/null 2>&1 || true
    warn_linger
    mkdir -p "$OUT/$name"
    MOUNTS=(-v "$OUT/$name:/results/$name" -v "$HERE/configs:/configs:ro")
    run_one "$container" "$name" MAIN=u1 SITE="${SITE:-aws}" JMH_HEAP="$JMH_HEAP" CONFIG="/configs/$config" \
      ${JMH_ARGS:+"JMH_ARGS=$JMH_ARGS"} -- "$@"
    check_limit "$container"
    echo "started u1 in $container, $config, tables ${*:-100 1000 10000} (memory $MEM, $CPUS CPUs, heap" \
      "$HEAP, fork heap $JMH_HEAP): run.sh logs $name 0; results in $OUT/$name" ;;
  status)
    filter=ce-bench-${1:-}
    docker ps -a --filter "name=$filter" --format 'table {{.Names}}\t{{.Status}}'
    for d in "$OUT"/${1:-*}; do
      [ -d "$d" ] || continue
      if [ -f "$d/state/u1.log" ]; then
        # u1's tree: its accepted lab runs, failed ones, captures, and its last lines
        echo "$(basename "$d"): $(find "$d/runs" -mindepth 3 -maxdepth 3 -name manifest.json \
          | wc -l) lab runs accepted, $(find "$d/failed" -mindepth 3 -maxdepth 3 \
          -name manifest.json 2> /dev/null | wc -l) failed, $(find "$d/captures" -mindepth 3 \
          -maxdepth 3 -name log.bin | wc -l) captures"
        tail -n 3 "$d/state/u1.log"
        continue
      fi
      manifests=$(find "$d" -mindepth 3 -maxdepth 3 -name manifest.json)
      total=$(echo "$manifests" | grep -c . || true)
      done_=0
      failed=0
      if [ -n "$manifests" ]; then
        # shellcheck disable=SC2086
        done_=$(grep -l '"finished"' $manifests | wc -l || true)
        # shellcheck disable=SC2086
        failed=$(grep -l '"failed"' $manifests | wc -l || true)
      fi
      echo "$(basename "$d"): $done_ finished, $failed failed, $((total - done_ - failed)) running"
    done ;;
  mem)
    ids=$(docker ps -q --filter name=ce-bench-)
    if [ -n "$ids" ]; then
      # shellcheck disable=SC2086
      docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}' $ids
    fi
    free -g ;;
  logs)
    [ $# -eq 2 ] || usage
    docker logs -f "ce-bench-$1-$2" ;;
  stop)
    [ $# -eq 1 ] || usage
    docker ps -aq --filter "name=ce-bench-$1-" | xargs -r docker rm -f ;;
  *) usage ;;
esac
