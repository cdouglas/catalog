#!/usr/bin/env bash
set -euo pipefail

BENCH_ROOT="$(cd "$(dirname "$0")" && pwd)"
CATALOG_ROOT="$(cd "$BENCH_ROOT/.." && pwd)"

ADMIS_CLASSES="$CATALOG_ROOT/intentlog-admissibility/target/classes"
DLOG_JAR="$CATALOG_ROOT/third-party-dlog/target/third-party-dlog-1.12.0-atomicio-SNAPSHOT.jar"
M2="$HOME/.m2/repository"
ANTLR_JAR="$M2/org/antlr/antlr-runtime/3.5.3/antlr-runtime-3.5.3.jar"
SLF4J_API="$M2/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar"
SLF4J_SIMPLE="$M2/org/slf4j/slf4j-simple/1.7.32/slf4j-simple-1.7.32.jar"

for p in "$ADMIS_CLASSES" "$DLOG_JAR" "$ANTLR_JAR" "$SLF4J_API" "$SLF4J_SIMPLE"; do
  if [ ! -e "$p" ]; then
    echo "MISSING: $p" >&2
    exit 1
  fi
done

CP_BASE_ENTRIES=(
  "$(cygpath -w "$ADMIS_CLASSES")"
  "$(cygpath -w "$DLOG_JAR")"
  "$(cygpath -w "$ANTLR_JAR")"
  "$(cygpath -w "$SLF4J_API")"
  "$(cygpath -w "$SLF4J_SIMPLE")"
)
CP_BASE=$(IFS=';'; echo "${CP_BASE_ENTRIES[*]}")

cd "$BENCH_ROOT"
rm -rf target/classes
mkdir -p target/classes/main target/classes/microbench target/classes/replay

echo "=== compile src/main ==="
javac --release 17 -cp "$CP_BASE" -d target/classes/main \
  $(find src/main/java -name '*.java')

CP_MICRO="$CP_BASE;$(cygpath -w "$BENCH_ROOT/target/classes/main")"
if find src/microbench/java -name '*.java' 2>/dev/null | grep -q .; then
  echo "=== compile src/microbench ==="
  javac --release 17 -cp "$CP_MICRO" -d target/classes/microbench \
    $(find src/microbench/java -name '*.java')
else
  echo "=== src/microbench: no sources, skipping ==="
fi

CP_REPLAY="$CP_BASE;$(cygpath -w "$BENCH_ROOT/target/classes/main");$(cygpath -w "$BENCH_ROOT/target/classes/microbench")"
if find src/replay/java -name '*.java' 2>/dev/null | grep -q .; then
  echo "=== compile src/replay ==="
  javac --release 17 -cp "$CP_REPLAY" -d target/classes/replay \
    $(find src/replay/java -name '*.java')
else
  echo "=== src/replay: no sources, skipping ==="
fi

CP_TEST="$CP_BASE;$(cygpath -w "$BENCH_ROOT/target/classes/main");$(cygpath -w "$BENCH_ROOT/target/classes/microbench");$(cygpath -w "$BENCH_ROOT/target/classes/replay")"
if find src/test/java -name '*.java' 2>/dev/null | grep -q .; then
  mkdir -p target/classes/test
  echo "=== compile src/test ==="
  javac --release 17 -cp "$CP_TEST" -d target/classes/test \
    $(find src/test/java -name '*.java')
fi

echo OK
