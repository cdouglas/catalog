# Calibration of conflict-encoding phases 2 and 3 (lamport-minus-properties, concern-vector,
# blind-append, the merge), anchored in the code as of phase 4 (blind-append's guards are also
# partition-vector's and manifest-window's): each mutant must fail an oracle.
MUTANTS="basever resetadvance noremoval noshift norest blindall noreparent nototals blindnoreset
  blindnoremoval"
# Equivalent, so no oracle can catch it: retention. The merge rewrites a branch's retention only
# for a record whose retention differs from the table's where it lands, and TableChange takes such
# a ref change for a reset, which Iceberg commits once, so neither an encoding nor the merge's
# probe admits it there. A probe of every rebase property (300 tries each, 2026-10-26) saw the
# merge rewrite no retention. (p3-calib's catch of it was the fuzzer's Bug 77 under lamport.)
EQUIVALENT="retention"
ORACLES=TestRebaseProperties,TestLamportMinusPropertiesEncoding,TestConcernVectorEncoding,TestBlindAppendEncoding,TestMultiWriterProperties
# Every rebase property at 3,000 tries: main15's unmutated run (2026-12-19, havoc at load ~30-100)
# took 7.8 h for the first twelve and 70 min for #14, past soaks' JOB_TIMEOUT of 9h.
MIN_TIMEOUT=16h

prepare() {
  # 3,000: blindnoreset fails aCommitRacingItsGuardsIsWhatItsRetryWouldCommit (a rollback of
  # main racing a commit that validates from the snapshot it read) at tries 256, 275 and 1,741
  # (2026-11-30, locally)
  tries $1/$T/TestRebaseProperties.java each 3000
  tries $1/$T/ConflictEncodingContract.java each 400
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a table's version set from the record's base, not from where it lands (S3)
    basever) mutate $M/ProtoCodec.java "int next = builder.tableVersion(id) + 1;" "int next = version + 1;" ;;
    # a ref moved to an existing snapshot counts as an advance, not a commit-once reset
    resetadvance) mutate $M/TableChange.java "        } else {
          reset.add(ref.refName);
          commitOnce = true;
        }" "        } else {
          advanced.add(ref.refName);
        }" ;;
    # snapshot removal is never stamped
    noremoval) mutate $M/ConcernVectorEncoding.java "    for (TableChange.Concern concern : change.concerns) {
      stamps.stampConcern(concern.ordinal(), version);" "    for (TableChange.Concern concern : change.concerns) {
      if (concern == TableChange.Concern.REMOVAL) {
        continue;
      }
      stamps.stampConcern(concern.ordinal(), version);" ;;
    # a merged manifest keeps its writer's sequence numbers and row ids
    noshift) mutate $M/Landing.java "    if (sequenceShift == 0 && rowShift == 0) {" "    if (true) {" ;;
    # lamport-minus-properties reads nothing but properties
    norest) mutate $M/LamportMinusPropertiesEncoding.java "      return null; // a versioned property change, or one with more, conflicts with any change
    }
    return Witness.of(base).concern(REST);" "      return null; // a versioned property change, or one with more, conflicts with any change
    }
    return Witness.of(base);" ;;
    # every producer is blind
    blindall) mutate $M/TableChange.java "      blind &= kind == Footprint.Kind.BLIND;" "" ;;
    # a merged snapshot keeps its writer's parent
    noreparent) mutate $M/Landing.java "          parents.put(add.snapshotId, head);" "" ;;
    # a merged snapshot keeps its writer's totals
    nototals) mutate $M/Landing.java "    return summary != null ? summary : add.summary;" "    return add.summary;" ;;
    # a merged ref keeps its writer's retention
    retention) mutate $M/Landing.java "    if (!stale || !added.contains(update.snapshotId)) {" "    if (true) {" ;;
    # a blind or validated record does not read its branch's resets
    blindnoreset) mutate $M/BlindAppendEncoding.java "        .ref(branch, ConcernStamps.Ref.RESET);" "        ;" ;;
    # a blind or validated record does not read a removal of snapshots since its base (a blind
    # one, of its parent or the snapshots added since; a validated one, any); locally, 2026-12-07,
    # the merging contracts' aRecordWhoseParentWasRemovedIsRejected (by its reason) and
    # blind-append's and partition-vector's
    # aRejectedRecordStaysRejectedOnceItsRetrysSnapshotIsRemoved (by S2)
    blindnoremoval) mutate $M/BlindAppendEncoding.java "    return keeps(witness, change, landing);" "    return witness;" ;;
  esac
}
