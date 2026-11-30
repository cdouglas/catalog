# Calibration of the merge's refusals (Landing.unmergeable; the 2026-11-17 review's C6, gap plan
# 2.8): a record admitted on a table changed since its read is finalized where it lands only when
# the merge can be (a conflict encoding judges whether it should). Each mutant drops one refusal,
# so such a record merges anyway: one that adds more than one snapshot to a table that has moved
# (moresnapshots), whose list is a file written for its base (listfile), that stages a snapshot,
# whose branch its record does not name (stagedmoved), that starts a fresh history on a branch
# with a head (freshhistory), or that removes a manifest its branch's head no longer has
# (removednothead).
# The rebase oracle compares what merged with Iceberg's retry; the contracts judge each rejection
# against copies of it landing later (S2), steering the extension to commits on main after a
# "merge:" rejection.
#
# Locally at 300 rebase tries (2/1): listfile caught by anAdmittedCommit at try 26; removednothead
# by five properties at tries 4 to 223; moresnapshots only once R could be a table transaction
# (gap plan 2.6: anAdmittedTransaction at try 194 of 1,000; a record of one snapshot never adds
# several). stagedmoved passed 300 tries of every property before its reach was added, a snapshot
# staged on a branch (TableScript's STAGED_APPEND, half the time), which found Bug 132 (staged
# snapshot merged as main's): the refusal then covered a staged snapshot only once main had moved,
# and one staged on another branch merged as main's. On havoc (p21-cal-unmergeable, b264cf1, 300
# each): listfile at 44-223, stagedmoved 6-177, removednothead 2-158; moresnapshots not caught at
# 300, hence 2,000 for the transaction property. The contracts' steering seldom fires: their
# records are rejected as "merge:" in about one try of 300.
#
# Equivalent, so no oracle can catch it: freshhistory. A parentless snapshot moved onto a ref the
# table has where the record lands is a reset there (TableChange; Bug 73 (replace merged as
# append)), so commit once, refused before the merge: a replace, or a table's first commit to a
# branch a racer has since given a head. What reaches the refusal is a table's first commit to a
# branch the table where it lands lacks, while main has a head. Iceberg's retry starts that from
# main's head (SnapshotUtil.latestSnapshot), its totals from 0 (the branch has no head) and its
# list main's with its own: how Landing finalizes it without the refusal. aMergedAppend's empty
# prefixes reach it (2026-11-30, the mutant instrumented: 98 such records in 2,000 tries, each
# merged as its retry commits). Its two failures on havoc were not on its line: p21's (try 275)
# was C35 (txn retry double-counts deletes) in the reference, p22's (try 588) the oracle's false
# positive fixed in d847db7 (a transaction that comes to an expiry); 9,000 tries of the transaction
# property at f05af18 and at 602f3f1 pass with it.
MUTANTS="moresnapshots listfile stagedmoved freshhistory removednothead"
EQUIVALENT="freshhistory"
ORACLES=TestRebaseProperties,TestBlindAppendEncoding,TestPartitionVectorEncoding,TestManifestWindowEncoding,TestConcernVectorEncoding

prepare() {
  # anAdmittedTransactionIsWhatItsRetryWouldCommit (#10) is the one property that reaches
  # moresnapshots (first failing try 194 locally): ten times that
  tries $1/$T/TestRebaseProperties.java 300 300 300 300 300 300 300 300 300 2000 300 300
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
    # a snapshot with no parent merges onto a branch that has a head (equivalent: above)
    freshhistory) mutate $M/Landing.java "      if (parent == null && head.getValue() != null) {" "      if (false) {" ;;
    # a manifest it removes need not be in its branch's head
    removednothead) mutate $M/Landing.java "            if (headList.stream().noneMatch(path -> path.endsWith(suffix))) {" "            if (false) {" ;;
  esac
}
