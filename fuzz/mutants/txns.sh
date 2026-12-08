# Calibration of catalog transactions beyond appends (the 2026-11-17 review's A6, and C3's catalog
# half; the gap plan's item 1.4; anchors as of its commit, renamebeforeuuid's as of Bug 124's, which
# stages renames after the loop, and of views' stage 2, whose view loop stages its renames alike): each mutant must fail an oracle. It runs at
# SNAPSHOT_BLOCK=2 SNAPSHOT_WINDOW=1 unless its launch sets a block. Before the item no fuzzer staged a drop, rename, create or
# namespace change in a catalog transaction: each mutant passed 300 tries of each fault property
# and 300/100 of the race fuzzer's. Tries below are the fault fuzzer's,
# faultyStorageNeverMisreportsACommit's first.
#
# nsdropfirst (a transaction's namespace drops staged before its table drops) fails at tries 1,514
# and 816: the progress rule (a commit refused as "not empty" whose effect applies, nothing racing
# it), on a drop of ns after its tables and views (a view keeps a namespace, and the seed has one
# in ns). txnpurgeafter, Bug 96's twin of drops.sh's purgeafter (the version a transaction purges
# read only after its commit lands, when the catalog no longer has it), fails at 43 and 993: the
# purge left the table's manifests and lists.
#
# The commit's stagings again (Bug 177 (txn rename refused on stale newest); anchors as of its
# second commit): norestage leaves a record rejected only on its writes that read nothing
# rejected, unstaged again; norestagerefusal leaves a change refused on the catalog's newest read
# refused, unasked of a fresh read; restageupdates applies a pinned table update, staged again on
# a fresh read after a refusal, to the table as that read has it, not only to the version the
# transaction read (a wrong commit). The regressions catch each: norestage in
# ATransactionRejectedOnItsBlindWrites (each case but the two that must not stage again) and the
# earlier regressions whose outcome the restage changed; norestagerefusal in
# ATransactionRenameIntoANameItsCatalogLastSawTaken (faultB2.1's trace); restageupdates in its
# aTableUpdateStaysBoundToTheTransactionsRead. So do the fuzzers, since their stale commits
# (the fault fuzzer's splice; the race fuzzer's changes aimed at its racer's): locally
# (2026-12-07, their default tries, unmutated clean), norestage fails the race fuzzer's
# aTransactionRaceEndsAsASerialRun at try 4 (a commit rejected on a drop's or rename's version
# alone, not staged again) and catalogMatchesModel at 5 (the progress rule);
# norestagerefusal catalogMatchesModel at 3 and faultyStorageNeverMisreportsACommit at 30 (a name
# refused that the catalog has free); restageupdates catalogMatchesModel at 21 and
# faultyStorageNeverMisreportsACommit at 50 (a pointer table's update landed past another
# writer's change of the table: the model holds it to the version the transaction loaded). The
# race fuzzer's racers run at its writes, after its commit staged, so it never refuses there:
# norestagerefusal and restageupdates are the fault fuzzer's alone.
#
# norestagestale (Bug 180 (txn staged on deleted metadata)) leaves a table whose metadata file the
# catalog's newest read names, deleted since by another writer's commits, failing the commit's
# staging there, unstaged again on a fresh read: the code before the fix. The regressions catch
# it in ATransactionStagedOnAReadWhoseMetadataFileIsGone (16 of its 16 cases). The fault fuzzer
# reaches it too rarely for this set's tries to count on: in soak p60-s-1,
# faultyStorageNeverMisreportsACommit's progress rule at tries 2,524, 11,138 and 12,719 of three
# of its six shards of 15,000 (none in round p60-r0's 90,000).
#
# Not reached at 1,000 tries of each (and the race fuzzer's 1,000/200), so not in the set:
# keptunknown (a transaction's kept versions deleted when its outcome is unknown too: it needs a
# non-purge drop in a transaction whose commit is unknown yet landed, which the registerable check
# would catch), and renamereplaced (a transaction's rename applied to a table replaced since it was
# loaded: it needs a drop and a create of the name between the load and the commit).
[ -n "${SNAPSHOT_BLOCK:-}" ] || { SNAPSHOT_BLOCK=2; SNAPSHOT_WINDOW=1; }
MUTANTS="nsdropfirst txnpurgeafter norestage norestagerefusal restageupdates norestagestale"
# The plan's "a staged rename applied before the uuid check": a failed check throws before the
# mutation commits, and the mutation keys a table's updates by the name the transaction read, so
# the order of staging changes nothing (it passed 1,000 tries of each, after)
EQUIVALENT="renamebeforeuuid"
ORACLES=TestCatalogFaultProperties,TestCatalogRaceProperties,TestCatalogRegressions

prepare() {
  # 10,000: txnpurgeafter fails catalogMatchesModel at try 993 (C8: ten times the margin); the
  # race fuzzer at its own tries (norestage at try 4)
  tries $1/$T/TestCatalogFaultProperties.java each 10000
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a commit rejected only on its writes that read nothing is not staged again on the read it
    # was rejected on
    norestage) mutate $M/LogCatalog.java "        if (!restages || !(e instanceof CommitFailedException) || lostTo == null
            || !staged.mutation.failsOnBlindWritesAlone(lostTo.state())) {
          throw e;
        }" "        if (true) {
          throw e;
        }" ;;
    # a change the commit refuses on its catalog's newest read, or a table there whose metadata
    # file is gone, is not staged again on a fresh read
    norestagerefusal) mutate $M/LogCatalog.java "      if (!restages || !(refusal(e) || e instanceof ChangedSinceReadException)) {
        throw e;
      }" "      if (true) {
        throw e;
      }" ;;
    # a table whose metadata file the catalog's newest read names is gone fails the commit's
    # staging there, unstaged again on a fresh read (a refusal still is)
    norestagestale) mutate $M/LogCatalog.java "      if (!restages || !(refusal(e) || e instanceof ChangedSinceReadException)) {
        throw e;
      }" "      if (!restages || !refusal(e)) {
        throw e;
      }" ;;
    # staged again on a fresh read after a refusal, a pinned table update applies to the table as
    # that read has it, not only to the version the transaction read
    restageupdates) mutate $M/LogCatalog.java "      new java.util.concurrent.CopyOnWriteArrayList<>();
" "      new java.util.concurrent.CopyOnWriteArrayList<>();
  private boolean restagedForMutant = false;
" \
      && mutate $M/LogCatalog.java "    StagedTransaction staged;
    try {
      staged = stageTransaction(commit, current);" "    restagedForMutant = false;
    StagedTransaction staged;
    try {
      staged = stageTransaction(commit, current);" \
      && mutate $M/LogCatalog.java "      restages = false; // staged on a fresh read: a conflict there is a real one
" "      restages = false; // staged on a fresh read: a conflict there is a real one
      restagedForMutant = true;
" \
      && mutate $M/LogCatalog.java "        if (!java.util.Objects.equals(
            currentMetadata.metadataFileLocation(), change.base().metadataFileLocation())) {" \
        "        if (!restagedForMutant && !java.util.Objects.equals(
            currentMetadata.metadataFileLocation(), change.base().metadataFileLocation())) {" ;;
    # a transaction's namespace drops are staged before its table drops
    nsdropfirst) mutate $M/LogCatalog.java "        case DROP:
          break;
      }
    }

    // The tables dropped keeping their files" "        case DROP:
          newCatalog.dropNamespace(change.namespace());
          break;
      }
    }

    // The tables dropped keeping their files" \
      && mutate $M/LogCatalog.java "    for (NamespaceChange change : commit.namespaceChanges()) {
      if (change.kind() == NamespaceChange.Kind.DROP) {
        newCatalog.dropNamespace(change.namespace());
      }
    }
" "" ;;
    # a transaction's rename is staged before the check that the table is the one it read, and
    # before the table's updates
    renamebeforeuuid) mutate $M/LogCatalog.java "      if (!java.util.Objects.equals(currentMetadata.uuid(), change.base().uuid())) {
        throw new CommitFailedException(
            \"Cannot commit transaction: table %s was replaced since the transaction read it\",
            tableId);
      }

      if (change.dropped()) {" "      if (change.renamedTo() != null) {
        newCatalog.renameTable(tableId, change.renamedTo());
      }
      if (!java.util.Objects.equals(currentMetadata.uuid(), change.base().uuid())) {
        throw new CommitFailedException(
            \"Cannot commit transaction: table %s was replaced since the transaction read it\",
            tableId);
      }

      if (change.dropped()) {" \
      && mutate $M/LogCatalog.java "          newCatalog.pin(tableId);
        }
      }

      if (change.renamedTo() != null) {
        renames.add(change);
      }
    }" "          newCatalog.pin(tableId);
        }
      }
    }" ;;
    # a transaction's rename applies to whatever table has the name when it commits, though it was
    # replaced since the transaction loaded it (its uuid unchecked)
    renamereplaced) mutate $M/LogCatalog.java "      if (!java.util.Objects.equals(currentMetadata.uuid(), change.base().uuid())) {
        throw new CommitFailedException(
            \"Cannot commit transaction: table %s was replaced since the transaction read it\",
            tableId);
      }

      if (change.dropped()) {" "      if (change.renamedTo() == null
          && !java.util.Objects.equals(currentMetadata.uuid(), change.base().uuid())) {
        throw new CommitFailedException(
            \"Cannot commit transaction: table %s was replaced since the transaction read it\",
            tableId);
      }

      if (change.dropped()) {" ;;
    # the version a transaction's drop kept is deleted when the commit's outcome is unknown too
    keptunknown) mutate $M/LogCatalog.java "  // SupportsCatalogTransaction
" "  static final List<String> KEPT = new java.util.concurrent.CopyOnWriteArrayList<>();

  // SupportsCatalogTransaction
" \
      && mutate $M/LogCatalog.java "      keptVersion(tableId, current, newCatalog::wroteAhead);" "      keptVersion(tableId, current, file -> {
        newCatalog.wroteAhead(file);
        KEPT.add(file);
      });" \
      && mutate $M/LogCatalog.java "    } catch (RuntimeException e) {
      cleanup.delete(newCatalog.abandonedFiles());
      throw e;
    }

    // The commit landed: a purge" "    } catch (RuntimeException e) {
      cleanup.delete(newCatalog.abandonedFiles());
      if (e instanceof org.apache.iceberg.exceptions.CommitStateUnknownException) {
        cleanup.delete(List.copyOf(KEPT));
      }
      KEPT.clear();
      throw e;
    }
    KEPT.clear();

    // The commit landed: a purge" ;;
    # Bug 96's twin of drops.sh's purgeafter: a transaction reads the version it purges only
    # after its commit lands, when the catalog no longer has it
    txnpurgeafter) mutate $M/LogCatalog.java "          purged.put(tableId, purgedVersion(tableId, () -> ops));" "          purged.put(tableId, null);" \
      && mutate $M/LogCatalog.java "    purged.forEach(this::purge);" "    purged.keySet().forEach(id -> {
      Purged version = null;
      try {
        version = purgedVersion(id, log.read());
      } catch (RuntimeException e) {
        // gone
      }
      purge(id, version);
    });" ;;
  esac
}
