# Calibration of what the multi-writer fuzzer allows of a commit that sends its record again under a
# new id (CatalogLog.send, Bug 176 (txn id minted at first read)): its floor or horizon passed the
# record's id before any copy applied, so replay rejected it unread (BEYOND_FLOOR,
# BEYOND_HORIZON). On storage that does not fail, a commit makes one conditional write a send: at
# most one more than its renewals, each but the last a record replay rejected, each under its own
# id. renewapplied sends a record that applied again under a new id, once: the copy, on the state
# the first made, takes effect again or is rejected, and the commit's first write, for a
# transaction that changes anything, changed the state. Locally (2026-12-07) every property
# catches it at 300 tries, first at try 1, but historyIsSerialExecutionOfAcknowledgedTransactions
# at try 6: on storage that does not fail by "a commit's record took effect and was sent again",
# on faulty storage by a commit reported rejected (its copy's rejection) that took effect. The
# example aRecordThatLandedPastTheHorizonIsSentAgainOnce does not: its renewed transactions change
# nothing. Equivalent: renewing a record rejected for a conflict (a renewal whatever the reason),
# whose copies replay rejects as it did the first (S2), so they change nothing: writes the oracle
# allows, one a renewal.
MUTANTS="renewapplied"
EQUIVALENT=""
ORACLES=TestMultiWriterProperties

prepare() {
  tries $1/$T/spec/TestMultiWriterProperties.java each 300
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a record that applied is sent again under a new id, once, but for the first commit through
    # a CatalogLog (the fuzzer's seed: its catalog's tables before any writer starts)
    renewapplied) mutate $M/CatalogLog.java "        Replica<CatalogState> landed = seen(runtime.commit(on, mutation.intention()));
        counts.committed.increment();" "        Replica<CatalogState> landed = seen(runtime.commit(on, mutation.intention()));
        if (renewals == 0 && counts.committed.sum() > 0) {
          counts.renewed.increment();
          on = landed;
          continue;
        }
        counts.committed.increment();" ;;
  esac
}
