# Calibration of the fault fuzzer's stability oracle (S2: a record replay rejected once is rejected
# on every later state; its id is not in the committed set, so a copy of it landing later is
# judged afresh), anchors as of the commit that added it: each mutant must fail an oracle. The
# fuzzer keeps every record replay rejects from the log's history (its checks fold the history,
# before any compaction folds a record into a checkpoint), fails a run in which a record whose id
# replay rejected applies later in the log, lands copies of them (TestCatalogFaultProperties'
# LATE_COPY: each must be rejected where it lands and change nothing), and at the drain judges a
# copy of each at the tail the schedule left. The set runs at SNAPSHOT_BLOCK=2 SNAPSHOT_WINDOW=1
# unless its launch sets a block, where paged histories put sealed rejections among the copies.
#
# absentonly (creates.sh) is a create by name that holds whatever names were freed since its read:
# a create rejected for a name taken applies from a late copy once the name is free again (the
# create ABA). It needs the fuzzer's late copy splice (lateCopies: a create raced at its first
# write, the name freed, a copy): without it, absentonly passed 1,000 tries of each property at
# 2/1 (2026-12-07). With it, locally at 2/1 (2026-12-07, four runs, shrinking off, the splice then
# drawing other shapes besides the create's two times in three):
# faultyStorageNeverMisreportsACommit failed at tries 54, 58 and 10 (and 8 on a seed jqwik reused),
# catalogMatchesModel at 105, 303, 351 and 42, each by S2 ("a copy of record ..., rejected where
# it landed (name: taken), is APPLIED at the log's tail"). Tries below are ten times the slowest.
#
# Not in the set: the halves of Bug 179's fix (sealed rejection not stable), sealnoline and
# sealnoparent, and the blind record's reads of a removal since its base, keptnosince and
# blindnoremoval, which merges.sh and phase3.sh calibrate (with the regressions
# TestCatalogRegressions$ARecordRejectedForASealedSnapshot and the encodings' contracts). This
# oracle did not catch them in 1,500 to 2,000 tries of each property at 2/1, splices aimed at their
# shapes included: their copies were held by a guard the mutant leaves (the other half of the
# sealing line's check, a parent still sealed, the window walk, a parent removed), and sealnoline
# holds only for a parent older than its base's last sequence number (a branch's head) from a
# writer that gives up, which no command of the fuzzer stages.
#
# The oracles at these tries run near a coverage floor, on main too: "manifests served from a
# dropped pool" (InlineManifestReach, floor 1%) was 7 of 528 inlining runs on main at 1,500 tries
# of faultyStorageNeverMisreportsACommit at 2/1, and 3 of 320 and 5 of 533, under it, in two runs
# of mutants (2026-12-07): read a failure's message before counting it a catch.
[ -n "${SNAPSHOT_BLOCK:-}" ] || { SNAPSHOT_BLOCK=2; SNAPSHOT_WINDOW=1; }
MUTANTS="absentonly"
EQUIVALENT=""
ORACLES=TestCatalogFaultProperties

prepare() {
  # catalogMatchesModel 3,510, faultyStorageNeverMisreportsACommit 580: ten times their slowest
  # first failures above (351 and 58)
  tries $1/$T/TestCatalogFaultProperties.java 3500 600
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a create by name holds whatever names were freed since its read (creates.sh)
    absentonly) mutate $M/ProtoCodec.java "    int removals = builder.namespaceRemovals(nsId);
    if (removals != read) {
      checkNotAhead(\"name\", \"removals\", removals, read);
      return \"name: a name freed since\";
    }" "" ;;
  esac
}
