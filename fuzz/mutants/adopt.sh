# Calibration of a commit's adoption of the catalog it landed in (errata D20) and, for a pointer
# table, of the metadata file it wrote (errata D26: the table's operations hold that file's
# metadata rather than reading it back, where the landed catalog names that file; anchors as of
# the D26 commit): each mutant must fail an oracle. adoptany holds the written metadata whatever
# file the landed catalog names (a replica that folded another writer's later update of the table
# would keep this commit's metadata under that writer's file: the next commit on the handle loses
# that writer's update); adoptunlisted holds the metadata as the commit staged it, before its
# inline-ML snapshots' lists were written to files (what a table leaving inline storage, or a
# writer that does not inline committing to an inline-ML table, names differs from its file).
# TestCommitReads holds a case each mutant fails (anUpdateLandingJustAfterACommitIsHeldAndKept;
# aTableLeavingInlineStorageHoldsItsFile, aWriterThatDoesNotInlineHoldsTheFileItWrote), and
# TestCatalogRaceProperties' racer D, just after A's write lands, then A's second commit through
# its handle, reaches adoptany (try 174 of 4,000 on the laptop, 2026-11-17).
#
# A commit to an inline table whose record landed on the version it read holds the metadata its
# builder made (LogCatalog.adopted; anchors as of that commit): adoptlater adopts it whatever the
# replica holds, after a record merged onto a changed table or with a later record of the table
# folded into the replica its commit landed in; leftunpinned has a made InlineSnapshot that a
# load drops before its list is made (InlineSnapshots.wrap's diff of lists) make its list of the
# newest pool rather than of the one it was made of; diffshallow has PersistentMap.diff skip a
# node both maps hold in one slot, so the snapshots made of lists changed below it are kept;
# heldkeepsdropped has a load keep serving the content of a manifest its pool dropped or holds
# without content now (the operations' diff of pools, LogCatalog.heldOf); stagenewestany has a
# commit stage on the catalog's newest read whatever version of the table it holds.
# TestAdoptedMetadata, TestInlineSnapshotReuse, TestPersistentMap, TestInlineManifestContent and
# TestCatalogRegressions (StaleInlineHandle, ACommitAfterAFailedRefresh) hold a case each, and the
# replay check (on in every oracle) holds each adoption to the load it replaces.
MUTANTS="adoptany adoptunlisted adoptlater leftunpinned diffshallow heldkeepsdropped stagenewestany"
EQUIVALENT=""
ORACLES=TestCatalogFaultProperties,TestCatalogRaceProperties,TestInlineDifferentialProperties,TestRebaseProperties,TestCommitReads,TestAdoptedMetadata,TestInlineSnapshotReuse,TestPersistentMap,TestInlineManifestContent,TestCatalogRegressions

prepare() {
  tries $1/$T/TestCatalogFaultProperties.java each 1500
  tries $1/$T/TestCatalogRaceProperties.java 20000 1000
  tries $1/$T/TestInlineDifferentialProperties.java each 600
  tries $1/$T/TestRebaseProperties.java each 300
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # the held metadata stands for whatever file the landed catalog names
    adoptany) mutate $M/LogCatalog.java "        if (written != null && metadataFile.equals(written.metadataFileLocation())) {" "        if (written != null) {" ;;
    # the held metadata is the commit's, before its inline-ML snapshots' lists were written
    adoptunlisted) mutate $M/LogCatalog.java "      written = TableMetadata.buildFrom(file)" "      written = TableMetadata.buildFrom(metadata)" ;;
    # a commit adopts the metadata it built whatever the replica it landed in holds of the table
    adoptlater) mutate $M/LogCatalog.java "      return after.tableVersion(tblId) == before.tableVersion(tblId) + 1 ? metadata : null;" \
      "      return metadata;" ;;
    # a made snapshot dropped before its list is made takes no pool along
    leftunpinned) mutate $M/LogCatalog.java "        madeEntries -= dropped.paths.size();
        if (dropped.pending) {
          dropped.pool = pool;
        }" "        madeEntries -= dropped.paths.size();" ;;
    # a load keeps serving the content of a manifest its pool no longer holds content for
    heldkeepsdropped) mutate $M/LogCatalog.java "              if (content != null) {
                after.put(path, content);
              } else {
                after.remove(path);
              }" "              if (content != null) {
                after.put(path, content);
              }" ;;
    # a commit stages on the catalog's newest read whatever version of the table it holds
    stagenewestany) mutate $M/LogCatalog.java "      if (newest != null && newest != read && holds(newest, base)) {" \
      "      if (newest != null) {" ;;
    # a diff of two maps skips a slot both hold as a node
    diffshallow) mutate $M/PersistentMap.java "          if (wasKey == null && nowKey == null) {
            diff((Node) wasValue, (Node) nowValue, shift + BITS, difference);
            continue;" "          if (wasKey == null && nowKey == null) {
            continue;" ;;
  esac
}
