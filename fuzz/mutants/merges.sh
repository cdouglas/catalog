# Calibration of the retry oracle's merged manifests (C2 (retry oracle never merges manifests))
# and mixed writer modes (C1 (list-file snapshots stamp nothing)); anchors as of the C1 commit:
# each mutant must fail an oracle. Half of TestRebaseProperties' tries and the contract's merge
# manifests (commit.manifest.min-count-to-merge 2) and add one to three files a commit, and
# TableViews.logical checks each manifest's minimum sequence number against its live entries' and
# its row id range. minseqshift moves the minimum sequence number of every
# manifest a stale record wrote, where only one above its base's last sequence number moves: a
# merged or rewritten manifest's older entries keep theirs, and a later merging commit drops delete
# files older than the minimum. (The catalog-transaction property,
# anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable, fails on it at try 2 locally,
# 2026-12-18: the views' manifests invariant.) blindunguarded lets a blind record that merged
# manifests land after its branch dropped manifests (blind-append's DROP read gone) even where a
# manifest it merged away is no longer in its branch's head (Landing's check skipped for blind
# records): the merged manifest brings back files the window removed. listfilestamp lets a
# snapshot with a manifest-list file (an inline-TM writer's, which sends no manifests) since a
# record's base go unseen: it drops both
# guards that refuse a merge past one, Bug 97's stamp (list-file writers stamp no partition: such a
# snapshot stamps every partition bucket) and Bug 187's walk (late copy passed head check: a merge
# needs an inline list of each snapshot its branch added since the record's base,
# Landing.inlineSinceBase; unmergeable.sh's headonly drops it alone). The oracles draw writers
# apart from R's mode (TestRebaseProperties aValidatedCommitIsWhatItsRetryWouldCommit's races, the
# contract's racer and extender), and run C1's race: an inline-TM writer's commit in R's partition,
# then an inline-ML writer's append elsewhere (the contract's
# aRecordPastAListFileWritersCommitIsJudgedAlike catches it by S2, partition-vector's at tries 9
# and 49 of 400 locally, 2026-12-08; the validated rebase property by Iceberg's retry, at try 205 of
# 300 then, and at 32 to 243 when the stamp alone made the mutant, p60-p62-cal-merges). Neither
# guard's loss alone fails C1's race: with headonly, as with the stamp alone, the contracts passed
# at 400 tries a property (locally, 2026-12-08).
# Equivalent: listfilestamponly, Bug 97's stamp alone (listfilestamp until Bug 187). Since Bug 187
# the walk refuses, on a record's own branch, every merge past a snapshot without an inline list
# since its base, whatever its partition; the stamp alone refuses besides only records whose branch
# never held that snapshot (partition stamps are the table's), which Iceberg's retry commits as
# they are. p64-cal-merges (fileio 1d1619c6) caught it nowhere, and its job's rejections moved from
# the stamps' reasons ("partition: delete files added" 515 times in the unmutated job, 35 in the
# mutant's) to Landing's ("merge: the head of its branch has no inline manifest list" 150 to 433,
# "merge: its branch's history back to its parent has a snapshot without an inline manifest list"
# 158 to 364); locally (2026-12-08) the contracts passed at 400 tries a property and the validated
# rebase property at 300.
# blindnodrop, blind-append's DROP read alone. A merging record lands only where every
# manifest it removes is still in its branch's head (Landing.unmergeable), and a snapshot that drops
# manifests is a merging producer's, which merges or rewrites the manifests the record merged away
# too: a probe of aBlindAppendIsWhatItsRetryWouldCommit (300 tries, 2026-11-18) saw the DROP stamp
# move under a merged blind record 8 times, each refused by Landing ("merge: a manifest it removes
# is not in its branch's head") or a concern; 1,000 tries admitted none past a moved DROP stamp.
# sealedlast undoes Bug 129's fix (sealed rejections misattributed): a table update explains its
# rejection by the conflict encoding's reason before the sealed snapshot it needed, so a merge whose
# parent a window sealed says its parent's summary is gone. The rebase oracle's paged twin (gap plan
# 2.9: in half the tries, an unpaged subject beside a paged twin) found the bug at tries 7 to 27 of
# four properties; it may reject a record the subject admits only for a reason that says sealed.
# writertime stamps a merged record's snapshot with its writer's time, not the landing table's
# where that is later (Landing.timestamp; SPEC_TM.md "Late-bound fields"): the snapshot log goes
# back by the window's length, which only TableViews.logical's order item sees (C5, gap plan 2.7;
# locally caught at tries 3 to 12 of 300 by five rebase properties). Since the order item holds a
# snapshot's log entry only to the entries of snapshots added before it (a commit's ref change on
# main is stamped after the snapshot it then adds, round p60-s-1), locally 2026-12-07 at tries 1
# to 8 of 300 by aMergedAppend..., aBlindAppend... and anAdmittedCommitIsWhatItsRetryWouldCommit.
# keptnoparent and keptnosince weaken what a blind record reads of a removal of snapshots since its
# base (ConcernEncoding.Kept, which replaced its read of any removal).
# keptnoparent drops the read of its parent, so a record whose parent an expiry removed passes the
# encoding and is refused only by the merge ("merge: the parent whose summary entries its snapshot
# takes is gone", or "its parent has no inline manifest list", which cannot tell a removed parent
# from one whose list was never inline): only the reasons see it, the contracts' and
# TestConflictAttribution's (locally, 2026-12-07: the three contracts'
# aRecordWhoseParentWasRemovedIsRejected; their properties pass at 400 tries). keptnosince drops
# the read of the snapshots added since its base, so a copy of a record rejected where it landed is
# admitted once its retry's snapshot (the same id and manifests) is removed (locally, 2026-12-07:
# blind-append's and partition-vector's aRejectedRecordStaysRejectedOnceItsRetrysSnapshotIsRemoved;
# manifest-window's window walk from the landing head keeps the copy rejected). validatedkept has a
# validated record read what a blind one does (ConcernVectorEncoding.keeps), where its retry
# validates the history from a snapshot the record does not name: a v3 position delete's from the
# table's first, so an expiry of snapshots older than its parent fails the retry ("Cannot determine
# history"), which the merge admits (found as a bug by a full local run of the rebase oracle, at
# try 153 of 300 of aCommitRacingItsGuardsIsWhatItsRetryWouldCommit; locally, 2026-12-07,
# aValidatedCommitWhoseHistoryExpiredIsWhatItsRetryWouldCommit, which draws such deletes, at try
# 40; the contracts pass).
# sealnoline and sealnoparent each drop half of Bug 179's fix (sealed rejection not stable;
# SnapshotSealing.crossedSinceBase): a record that adds snapshots, landing past its base, conflicts
# where the sealing line crossed since then the block after its base's last sequence number
# (sealnoline drops it) or the block of its parent (sealnoparent). Without it, a copy of a record
# rejected for its sealed parent or window, whose writer gave up and deleted its manifests,
# applies once tags bring what it needed back inline. No fuzzer reaches that: the contract's and
# the rebase oracle's R retries until it lands (its retry's snapshot then holds every copy), and
# the paged twin judges R's record once. TestCatalogRegressions$ARecordRejectedForASealedSnapshot
# does, at paging 2/1 of its own: sealnoline fails its branch case by S2 (a copy applies) and its
# history and window cases by reason; sealnoparent fails its case of a parent at a block's end by
# S2.
# mainresetunread undoes Bug 188's fix (absent branch read main's head): a record whose chain lands
# off the snapshot it was built on (its branch absent where it lands, so the chain lands on main's
# head, or moved since) does not read main's resets, so a copy of a record refused on main's head
# after main was reset (its list a file, or, under manifest-window, R's parent no ancestor of it)
# applies once main is set back or its branch is created on that head. No fuzzer has reached it:
# the rebase oracle at 100 tries a property (seed 187187) judged every R alike with the fix and
# without, its windows seldom resetting main under a commit to another branch.
# TestCatalogRegressions$ARecordOnABranchTheTableLacks catches it (locally, 2026-12-08: 16 of its
# 24 cases, 7 by S2, 6 by a record the fix refuses merging where it landed, 3 by the reason).
# blindfastupgraded, equivalent under this code's writers: the merge check judges a blind append by
# the manifests it adds alone (Landing.blindOnNumberedLists) also where the table's pool keeps data
# manifests without row ids. The two verdicts differ only where the list the record lands on names
# such a manifest and the record's own manifests have row ids. A writer on v3 never sends that: its
# list writer gives row ids to every manifest it keeps, so a commit on such a list restates pooled
# manifests and writes a metadata file (LogCatalog.restatesAManifest); a record written before the
# upgrade has no row ids on its own manifests, which the fast path refuses as the whole list does;
# and a reset onto a snapshot from before the upgrade stops every merging encoding before Landing.
# rp-cal-merges (image ce-fuzz:p65rp, fileio c4271f11, the replay check on) caught it nowhere. The
# pool's count is kept as a guard for other writers' records, as phase4's row-id rules are.
MUTANTS="minseqshift blindunguarded listfilestamp sealedlast writertime keptnoparent keptnosince
  validatedkept sealnoline sealnoparent mainresetunread"
EQUIVALENT="listfilestamponly blindnodrop blindfastupgraded"
ORACLES=TestRebaseProperties,TestBlindAppendEncoding,TestPartitionVectorEncoding,TestManifestWindowEncoding,TestCatalogRegressions\$ARecordRejectedForASealedSnapshot,TestCatalogRegressions\$ARecordOnABranchTheTableLacks

prepare() {
  tries $1/$T/TestRebaseProperties.java each 300
  tries $1/$T/ConflictEncodingContract.java each 400
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # every manifest a stale record wrote has its minimum sequence number moved
    minseqshift) mutate $M/Landing.java "      if (minSequenceNumber > baseLastSequenceNumber) {" "      if (true) {" ;;
    # a merged blind record lands where its branch dropped manifests, even ones it merged away
    blindunguarded) mutate $M/BlindAppendEncoding.java "    if (!change.drops.isEmpty()) {
      witness.ref(change.advanced.iterator().next(), ConcernStamps.Ref.DROP);
    }
" "" && mutate $M/Landing.java "          if (ManifestSuffixes.firstEndingNone(removed, headList) != null) {" "          if (ManifestSuffixes.firstEndingNone(removed, headList) != null
              && (adds.get(first).footprint == null
                  || adds.get(first).footprint.kind != Footprint.Kind.BLIND)) {" ;;
    # a snapshot with a manifest-list file since a record's base goes unseen: it stamps no partition
    # (Bug 97), and a merge needs an inline list of its branch's head alone (Bug 187)
    listfilestamp) mutate $M/BlindAppendEncoding.java "      if (!add.manifestListSuffix.isEmpty()) {" "      if (false) {" \
      && mutate $M/Landing.java "      if (!inlineSinceBase(head.getValue(), parent, delta.baseLastSequenceNumber, table, builder,
          tableId)) {" "      if (false) {" ;;
    # a rejection explained by the encoding before the sealed snapshot it needed (Bug 129)
    sealedlast) mutate $M/ProtoCodec.java "      String needed = sealedSnapshotNeeded(builder);
      if (needed != null) {
        return needed;
      }
      checkResolved(builder);
      String why = ConflictEncodings.rejection(table(), builder);
      if (why != null) {
        return why;
      }" "      String why = ConflictEncodings.rejection(table(), builder);
      if (why != null) {
        return why;
      }
      String needed = sealedSnapshotNeeded(builder);
      if (needed != null) {
        return needed;
      }
      checkResolved(builder);" ;;
    # a merged record keeps its writer's time where the landing table's is later (C5)
    writertime) mutate $M/Landing.java "  long timestamp(long writer) {
    return stale ? Math.max(writer, table.lastUpdatedMillis()) : writer;" "  long timestamp(long writer) {
    return writer;" ;;
    # a record's parent need not be in the table where it lands, once snapshots were removed
    keptnoparent) mutate $M/ConcernEncoding.java "      for (long parent : parents) {
        if (table.snapshot(parent) == null && !landing.sealed(parent)) {
          return \"removal: its parent\";
        }
      }
" "" ;;
    # ... nor the snapshots added since its base
    keptnosince) mutate $M/ConcernEncoding.java "      if (since == 0) {
        return null;
      }" "      if (true) {
        return null;
      }" ;;
    # a validated record reads what a blind one does of a removal, not any removal since its base
    validatedkept) mutate $M/ConcernVectorEncoding.java "    if (!change.blind" "    if (!change.validated" ;;
    # a record that adds snapshots past its base is not refused for the block after its base (Bug 179)
    sealnoline) mutate $M/SnapshotSealing.java "    if (line >= SnapshotPages.blockOf(baseLast + 1, block)) {
      return \"sealed: a snapshot added since its base\";
    }
" "" ;;
    # ... nor for its parent's block (Bug 179)
    sealnoparent) mutate $M/SnapshotSealing.java "          if (k > atBase && k <= line) {" "          if (false) {" ;;
    # a record whose chain lands off its parent reads nothing of main (Bug 188)
    mainresetunread) mutate $M/ConcernVectorEncoding.java "    if (!SnapshotRef.MAIN_BRANCH.equals(ref) && change.landsOffItsParent(ref, landing.table())) {" "    if (false) {" ;;
    # a blind append's merge judged by the manifests it adds alone (Landing.blindOnNumberedLists)
    # also where the table's pool keeps data manifests without row ids, written before its
    # upgrade to v3 (equivalent, above; the replay check judges the whole list too)
    blindfastupgraded) mutate $M/Landing.java "    return builder.poolUnnumbered(tableId) == 0;" "    return true;" ;;
    # Bug 97's stamp alone (equivalent, above)
    listfilestamponly) mutate $M/BlindAppendEncoding.java "      if (!add.manifestListSuffix.isEmpty()) {" "      if (false) {" ;;
    # blind-append's read of dropped manifests alone (equivalent, above)
    blindnodrop) mutate $M/BlindAppendEncoding.java "    if (!change.drops.isEmpty()) {
      witness.ref(change.advanced.iterator().next(), ConcernStamps.Ref.DROP);
    }
" "" ;;
  esac
}
