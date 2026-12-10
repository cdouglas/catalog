# Calibration of a client's memory bound (docs/CLIENT_MEMORY.md; anchors as of the commit that
# added it): each mutant must fail an oracle. dropfieldsalways evicts a table's fields where it has
# no bytes (a table changed since the last checkpoint, whose fields are canonical), and
# dropmetadataalways the metadata of a table made of metadata alone; leavewithoutbytes has a
# checkpoint leave a table it gave no bytes without its fields; neverevict holds every table
# whatever the budget, nopromote never moves a table used twice to protected, and evictkeepsmade
# drops a table's InlineTable forms but keeps the snapshots and pages its loads made;
# lengthholdsversion has the length a table's FileIO keeps of an earlier version hold that version
# (InlineTable.encodedLength), and with it the metadata a load made of it.
#
# A test JVM's replay check encodes every fold, which gives each table its bytes, so the suites and
# fuzzers (which run with it) evict through the bytes branch only: the no-bytes branches
# (dropfieldsalways, dropmetadataalways, leavewithoutbytes) are TestClientMemory's
# anInlineTableKeepsItsCanonicalForm's to catch.
MUTANTS="dropfieldsalways dropmetadataalways leavewithoutbytes neverevict nopromote evictkeepsmade lengthholdsversion"
EQUIVALENT=""
ORACLES=TestClientMemory,TestDecodedResidency,TestInlineSnapshotReuse,TestLocalCatalog,TestCatalogFaultProperties

prepare() {
  tries $1/$T/TestCatalogFaultProperties.java each 300
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # eviction drops the fields of a table that has no bytes
    dropfieldsalways) mutate $M/InlineTable.java "    loaded = null;
    if (bytes != null) {
      fields = null;
      metadata = null;
    } else if (fields != null || pending != null) {" "    loaded = null;
    fields = null;
    if (bytes != null) {
      metadata = null;
    } else if (fields != null || pending != null) {" ;;
    # eviction drops the metadata of a table made of metadata alone
    dropmetadataalways) mutate $M/InlineTable.java "    } else if (fields != null || pending != null) {
      metadata = null;
    }" "    } else {
      metadata = null;
    }" ;;
    # a checkpoint leaves a table it gave no bytes without its fields
    leavewithoutbytes) mutate $M/InlineTable.java "  void leaveEncoded() {
    if (bytes != null) {" "  void leaveEncoded() {
    if (true) {" ;;
    # the catalog holds every table whatever its budget
    neverevict) mutate $M/DecodedResidency.java "    if (bound < 0 || probationWeight + protectedWeight <= bound) {
      return List.of();" "    if (true) {
      return List.of();" ;;
    # a second use leaves a table in probation
    nopromote) mutate $M/DecodedResidency.java "    } else {
      entry.segment = Segment.PROTECTED;
    }" "    }" ;;
    # an eviction keeps the snapshots and pages the table's loads made
    evictkeepsmade) mutate $M/LogCatalog.java "        TableSnapshots held = tables.remove(tblId);" \
      "        TableSnapshots held = tables.get(tblId);" ;;
    # an earlier version's length holds the version, and the metadata a load made of it
    lengthholdsversion) mutate $M/InlineTable.java "      InlineTable held = version.get();" \
      "      InlineTable held = InlineTable.this;" ;;
  esac
}
