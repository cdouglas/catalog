# Calibration of how replay judges a record of several actions (the 2026-11-17 review's C3, gap
# plan 2.6): an intention applies only if every action verifies on the state before it. The
# mutant judges its first action alone, so a catalog transaction whose later table update (or
# drop, rename, create) conflicts lands anyway. The fuzzers that race catalog transactions across
# tables are the fault fuzzer (transactions preempted by another writer's commit), the race fuzzer
# (CATALOG_TXN racing a fourth writer's operation), and the rebase oracle for catalog
# transactions' writes (TestRebaseProperties
# .anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable: windows move both of a
# transaction's tables; locally, 2026-12-18, it failed at try 2, and at try 6 once its races
# were drawn by encoding: the record applied its first table's update, the second's rejected). It runs at SNAPSHOT_BLOCK=2 SNAPSHOT_WINDOW=1 unless its
# launch sets a block.
[ -n "${SNAPSHOT_BLOCK:-}" ] || { SNAPSHOT_BLOCK=2; SNAPSHOT_WINDOW=1; }
MUTANTS="firstactiononly"
EQUIVALENT=""
ORACLES=TestCatalogFaultProperties,TestCatalogRaceProperties,TestRebaseProperties#anAdmittedCatalogTransactionIsWhatItsMembersCommitTableByTable

prepare() {
  tries $1/$T/TestCatalogFaultProperties.java each 5000
  tries $1/$T/TestCatalogRaceProperties.java 20000 2000
  tries $1/$T/TestRebaseProperties.java each 300
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # an intention verifies by its first action only
    firstactiononly) mutate $M/ProtoCodec.java "      checkWellFormed(builder);
      for (Action action : actions) {
        if (!action.verify(builder)) {
          return false;" "      checkWellFormed(builder);
      for (Action action : actions.subList(0, Math.min(1, actions.size()))) {
        if (!action.verify(builder)) {
          return false;" ;;
  esac
}
