#!/bin/bash
# check-mutants.sh [set...]: puts back every mutant of each calibration set (default: all of
# them), one at a time in a scratch worktree of COMMIT (default HEAD), as `ce-fuzz calib` does,
# and names each that does not apply or changes nothing. A mutant is an exact-text replacement
# anchored in the code as its set's last commit left it, so a change to the lines it patches
# drops it from a calibration with no more than "the mutant does not apply" in the summary (three
# did so in main15's, after Bugs 193 and 194): run this before packaging one. It compiles nothing.
# Exit 1 if any of MUTANTS fails; the EQUIVALENT ones (never run) are reported apart.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(git -C "$HERE" rev-parse --show-toplevel)
COMMIT=${COMMIT:-HEAD}
T=iceberg-fileio-catalog/src/test/java/org/apache/iceberg/io
M=iceberg-fileio-catalog/src/main/java/org/apache/iceberg/io

# as ce-fuzz's
mutate() {
  python3 - "$@" <<'PY'
import sys
f, old, new = sys.argv[1:4]
s = open(f).read()
if s.count(old) != 1:
    sys.exit('%s: %d occurrences of the anchor, not 1:\n%s' % (f, s.count(old), old))
open(f, 'w').write(s.replace(old, new))
PY
}

TMP=$(mktemp -d)
W=$TMP/wt
git -C "$ROOT" worktree add -q --detach "$W" "$COMMIT" || exit 2
trap 'git -C "$ROOT" worktree remove --force "$W"; rm -rf "$TMP"' EXIT

if [ $# -eq 0 ]; then
  set -- $(cd "$HERE/mutants" && ls *.sh | sed 's/\.sh$//')
fi
failed=0
for set in "$@"; do
  [ -f "$HERE/mutants/$set.sh" ] || { echo "$set: no mutants/$set.sh"; failed=1; continue; }
  # each set in its own shell: they define the same names
  (
    # shellcheck source=/dev/null
    . "$HERE/mutants/$set.sh"
    bad=0; n=0
    for m in $MUTANTS ${EQUIVALENT:-}; do
      kind=; case " ${EQUIVALENT:-} " in *" $m "*) kind=" (equivalent)" ;; esac
      err=$(cd "$W" && mutant "$m" $M $T 2>&1)
      if [ $? -ne 0 ]; then
        echo "$set/$m$kind: does not apply: $(echo "$err" | head -1)"
        [ -z "$kind" ] && bad=1
      elif git -C "$W" diff --quiet; then
        echo "$set/$m$kind: changes nothing"
        [ -z "$kind" ] && bad=1
      fi
      git -C "$W" checkout -q -- .
      n=$((n + 1))
    done
    echo "$set: $n mutants checked"
    exit $bad
  ) || failed=1
done
exit $failed
