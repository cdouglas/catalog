# Calibration of a summary's derived counts (catalog.proto CompactSummary, SPEC_TM.md "Derived
# counts"): a record states a total, or an inline list's manifests-created or manifests-kept, only
# where the summary differs from what replay derives on the record's base, names it absent where
# the summary lacks one replay derives there, and replay derives the rest where the record lands:
# on its base as its writer had them, past it as Iceberg's retry counts them there. writeromits
# leaves out a count that differs (Landing.elide): replay derives another value on the base, so a
# snapshot staged on a branch the table lacks, or a summary no producer made, loads with counts its
# writer did not commit. staleparent counts a merged record's totals from its writer's parent, not
# from its branch's head where it lands (Landing.of); staleparentlist its manifest counts from its
# writer's parent's list (Bug 178 (merged snapshot keeps base's kept) again, by the derivation).
# acceptsequal and acceptsabsent accept, on the record's base, a count stated as replay derives it
# and one named absent where replay derives none: values no writer sends, which must fail the read
# (strict replay). The rebase oracle's logical view holds the totals, not the manifest counts (a
# list's layout is the merge's), which CheckpointRoundTrip.malformedLists checks on every write
# against the list; the delta and differential properties hold every summary entry.
# Locally (2026-12-07, at prepare's tries, shrinking off; the oracles pass unmutated):
# - writeromits: TheDerivedCountsOfASnapshotsSummary's staged-branch case;
#   deltaReplaysToTheCommittedMetadata at try 41, inlineCatalogReadsLikeAPointerCatalog at 15.
# - staleparent: TheDerivedCountsOfASnapshotsSummary's merged case; the rebase oracle's subject
#   ends unlike its reference: aMergedAppendAfterAnUpgradeIsWhatItsRetryWouldCommit at try 1,
#   aValidatedCommitIsWhatItsRetryWouldCommit at 3, aCommitAfterAMergedRecordIsWhatItsRetryWould-
#   Commit at 5, aValidatedCommitRacingRemovals... at 7, aBlindAppend... at 10,
#   aCommitRacingItsGuards... at 40, anAdmittedCommit... at 57, aMergedAppend... at 72,
#   anAdmittedTransaction... at 134, and the example aDeleteAfterManifestsWithoutLiveFiles....
# - staleparentlist: all 18 cases of TheManifestCountsOfAMergedSnapshot and the merged case; the
#   rebase oracle's malformedLists in the same nine properties, from try 1 (aMergedAppend...,
#   aCommitAfterAMerged...) to 146 (anAdmittedCommit...), and the example
#   aMergedAppendInASpecAReplaceUnbound....
# - acceptsequal, acceptsabsent: their TheDerivedCountsOfASnapshotsSummary cases alone; no fuzzer
#   writes the values they accept, as no writer does.
MUTANTS="writeromits staleparent staleparentlist acceptsequal acceptsabsent"
EQUIVALENT=""
ORACLES='TestCatalogRegressions$TheDerivedCountsOfASnapshotsSummary,TestCatalogRegressions$TheManifestCountsOfAMergedSnapshot,TestInlineDeltaProperties,TestInlineDifferentialProperties,TestRebaseProperties'

prepare() {
  tries $1/$T/TestRebaseProperties.java each 300
  tries $1/$T/TestInlineDeltaProperties.java each 400
  tries $1/$T/TestInlineDifferentialProperties.java each 200
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a count that differs from what replay derives on the base is left out too
    writeromits) mutate $M/Landing.java "        } else if (value.equals(count)) {
          stated.remove(key);" "        } else if (count != null) {
          stated.remove(key);" ;;
    # a merged record's totals count from its writer's parent, not its branch's head there
    staleparent) mutate $M/Landing.java "              : previous(chainBranches.get(first), parent, table);" "              : previous(chainBranches.get(first), add.parentSnapshotId, table);" ;;
    # a merged record's manifest counts count its writer's parent's list (Bug 178)
    staleparentlist) mutate $M/Landing.java "          parentSize = builder != null ? builder.snapshotManifestPaths(tableId, parent).size() : 0;" "          parentSize = builder != null
              ? builder.snapshotManifestPaths(tableId, add.parentSnapshotId).size() : 0;" ;;
    # a count stated as replay derives it on the base applies
    acceptsequal) mutate $M/Landing.java "      if (stated.equals(value)) {" "      if (stated.equals(value) && false) {" ;;
    # a count named absent where replay derives none on the base applies
    acceptsabsent) mutate $M/Landing.java "      if (value == null) {
        throw new ProtoCodec.UndefinedValueException(" "      if (value == null && false) {
        throw new ProtoCodec.UndefinedValueException(" ;;
  esac
}
