# Calibration of a writer's judgment of the snapshot-log entries its commit adds
# (InlineDeltaCodec.addedToLog, which decides with replayLogsAsTheWriterDid whether a delta replays
# to the log its writer built; anchors as of that commit): each mutant must fail an oracle.
# rollbacknew counts every entry after the base's run new unread, so main moved back onto a
# snapshot the base logged at that time (a rollback, a fast-forward) is an entry the base lacks;
# runassumed takes any log for the base's run and others after it, so a commit that trims the
# base's log (an expiry) and logs main's move misses that entry. Under the replay check (on in
# every oracle) each answer is held to the whole log's comparison; TestInlineDelta's
# SnapshotLogFromItsTail holds a case each mutant fails (mainMovedBackOntoAnOlderSnapshotIsLookedFor-
# InTheBase, aWriterKeepsTheBaseEntriesAndAppends).
#
# First calibration (havoc, atl-cal-snapshotlog, 2026-12-10): runassumed fails the delta property
# at try 86 (the replay check's whole comparison, a trimmed log's commit) besides TestInlineDelta;
# the differential passes 600 tries of each property. rollbacknew fails TestInlineDelta alone: the
# properties pass their tries, as no schedule moves main back onto a snapshot at the millisecond
# its base logged it, and where one did the delta it lets through replays to the same log.
MUTANTS="rollbacknew runassumed"
EQUIVALENT=""
ORACLES=TestInlineDelta,TestInlineDeltaProperties,TestInlineDifferentialProperties

prepare() {
  tries $1/$T/TestInlineDeltaProperties.java 5000
  tries $1/$T/TestInlineDifferentialProperties.java each 600
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # an entry after the run is new unread, for a snapshot the base holds too
    rollbacknew) mutate $M/InlineDeltaCodec.java "      if (adds.test(entry.snapshotId()) || !old.contains(entry)) {" \
      "      if (true) {" ;;
    # any log is the base's run, through the base's last entry, and others after it
    runassumed) mutate $M/InlineDeltaCodec.java "    if (InlineTableMetadata.extendsLog(log, old)) {
      return old.size();" "    if (true) {
      return old.size();" ;;
  esac
}
