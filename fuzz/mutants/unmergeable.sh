# Calibration of the merge's refusals (Landing.unmergeable; the 2026-11-17 review's C6, gap plan
# 2.8): a record admitted on a table changed since its read is finalized where it lands only when
# the merge can be (a conflict encoding judges whether it should). Each mutant drops one refusal,
# so such a record merges anyway: one that adds more than one snapshot to a table that has moved
# (moresnapshots), whose list is a file written for its base (listfile), that stages a snapshot,
# whose branch its record does not name (stagedmoved), or that removes a manifest its branch's
# head no longer has (removednothead).
# The rebase oracle compares what merged with Iceberg's retry; the contracts judge each rejection
# against copies of it landing later (S2), steering the extension to commits on main after a
# "merge:" rejection.
#
# Locally at 300 rebase tries (2/1): listfile caught by anAdmittedCommit at try 26; removednothead
# by five properties at tries 4 to 223; moresnapshots only once R could be a table transaction
# (gap plan 2.6: anAdmittedTransaction at try 194 of 1,000; a record of one snapshot never adds
# several), and a catalog transaction (anAdmittedCatalogTransaction at try 154 of 2,000,
# 2026-12-18, and 179 once its races were drawn by encoding, by the views' sequence-number
# invariant: R's second snapshot kept a file of its
# first at the number R's writer gave it, where the first had moved it past the window's). stagedmoved passed 300 tries of every property before its reach was added, a snapshot
# staged on a branch (TableScript's STAGED_APPEND, half the time), which found Bug 132 (staged
# snapshot merged as main's): the refusal then covered a staged snapshot only once main had moved,
# and one staged on another branch merged as main's. On havoc (p21-cal-unmergeable, b264cf1, 300
# each): listfile at 44-223, stagedmoved 6-177, removednothead 2-158; moresnapshots not caught at
# 300, hence 2,000 for the transaction property. The contracts' steering seldom fires: their
# records are rejected as "merge:" in about one try of 300.
#
# Beside them, the reset that keeps a fresh history from the merge (freshadvance): a parentless
# snapshot moved onto a ref the table has where it lands is a reset there (TableChange; Bug 73
# (replace merged as append)), commit once. A replace's record restates its schema, spec and sort
# order (Bug 81 (replace merged over schema change)), commit once by those, so the fuzzers'
# replaces never need the reset; a record that does not restate them, Bug 73's hand-made one
# (TestCatalogRegressions' ReplaceIsNotAnAppend), does: without the reset it merges as an append.
# Without it TestConflictMatrix's first append to main racing another's merges too (as its retry
# would commit it, but the matrix says it conflicts). Locally (2026-11-30): ReplaceIsNotAnAppend
# fails under each of its five encodings, and the matrix's row.
#
# headonly undoes Bug 187's fix (late copy passed head check): a chain re-parented onto its
# branch's head needs an inline list of the head alone, not of each snapshot its branch added since
# the record's base back to its parent. A record refused because the head had a list file (an
# inline-TM writer's commit) then has a copy apply once an inline-ML writer appended on that head,
# sending its whole list (soak p62-s, the fault fuzzer's S2 oracle, faultB1.2 at try 10,926 under
# partition-vector). TestCatalogRegressions$ARecordRejectedForAHeadWithoutAnInlineList fails 5 of
# its 12 cases by S2 (a copy applies): blind-append and partition-vector, on main and on a branch
# the table lacks, and concern-vector on that branch.
MUTANTS="moresnapshots listfile stagedmoved removednothead freshadvance headonly"
EQUIVALENT=""
ORACLES=TestRebaseProperties,TestBlindAppendEncoding,TestPartitionVectorEncoding,TestManifestWindowEncoding,TestConcernVectorEncoding,TestConflictMatrix,TestCatalogRegressions

prepare() {
  # anAdmittedTransactionIsWhatItsRetryWouldCommit (#11) and
  # anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable (#14) are the properties that
  # reach moresnapshots (first failing tries 194 and 179 locally): ten times that
  tries $1/$T/TestRebaseProperties.java 300 300 300 300 300 300 300 300 300 300 2000 300 300 2000
  tries $1/$T/ConflictEncodingContract.java each 400
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a record that adds more than one snapshot merges onto a table that has moved
    moresnapshots) mutate $M/Landing.java "    if (adds.size() > 1 && (moved || !landing.parents.isEmpty())) {" "    if (false) {" ;;
    # a snapshot whose list is a file, written for its base, merges
    listfile) mutate $M/Landing.java "      if (!add.manifestListSuffix.isEmpty()
          && (moved || landing.parents.containsKey(add.snapshotId))) {" "      if (false) {" ;;
    # a staged snapshot merges, as main's (Bug 132's refusal)
    stagedmoved) mutate $M/Landing.java "      if (!chained.contains(add.snapshotId)) {" "      if (false) {" ;;
    # a manifest it removes need not be in its branch's head
    removednothead) mutate $M/Landing.java "          if (ManifestSuffixes.firstEndingNone(removed, headList) != null) {" "          if (false) {" ;;
    # a ref the table has, moved to a snapshot that starts a fresh history, is an advance
    freshadvance) mutate $M/TableChange.java "        boolean fresh = current != null && startsAfresh(ref.snapshotId, added, parents);" "        boolean fresh = false;" ;;
    # a merge needs an inline list of its branch's head alone, not of its history since its base
    headonly) mutate $M/Landing.java "      if (!inlineSinceBase(head.getValue(), parent, delta.baseLastSequenceNumber, table, builder,
          tableId)) {" "      if (false) {" ;;
  esac
}
