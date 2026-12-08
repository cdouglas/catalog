# Calibration of inline manifests (docs/INLINE_MANIFESTS.md; anchors as of branch inline-manifests,
# 2026-12-01, with its counts): each mutant breaks MI2 (every manifest a retained snapshot names
# resolves) or MI3 (a regenerated manifest is its writer's file), and must fail an oracle. It runs
# with MANIFEST_CONTENT=true, so the differential property's inline catalogs hold content too (the
# fault and race fuzzers draw it per writer), and at SNAPSHOT_BLOCK=2 SNAPSHOT_WINDOW=1, so sealed
# pages carry content (mfpaged needs them), unless its launch sets them.
#   mfbuffers    a load forgets every manifest a producer wrote, also those of commits that have
#                not landed: Iceberg's retry after a conflict names one nothing holds (MD5)
#   mfflushlate  a record past the update size takes a manifest's content out without writing its
#                file (MD3)
#   mfnoexport   an eviction or non-purge drop writes its list files and metadata file, and no
#                held manifest (MD7)
#   mflistfiles  a commit whose new snapshot has a list file (a writer that keeps lists in files)
#                writes none of the held manifests it names (MD7)
#   mfnoschema   a commit removing schemas writes none of their manifests first (MD9)
#   mfpaged      no page is found to hold a manifest's content: a sealed snapshot's manifests have
#                nothing to serve them (MD6)
#   mfpageone    a path whose page the catalog's index drops (an expiry removed its snapshots) is
#                forgotten, though another page it indexed, a later snapshot's, holds it: a retained
#                snapshot's manifest has neither content nor a file (MD6, MI2)
#   mfheader     the FileIO regenerates a manifest's header from the table's newest schema, not the
#                one it was written with (MI3: what it serves and writes out is not the writer's file)
#   mfretired    the content a commit drops from the pool is not kept: an expiry's cleanup cannot
#                read the manifests it removed, and leaves the data files only they reach (MD1)
#   mfdropall    every load, not only the commit's own, replaces what the table's FileIO serves of
#                the content its commit dropped: the refresh an expiry's cleanup starts with
#                forgets the manifests it removed (MD1)
#   mfevictfirst a record past the log's bound evicts a table while an update in it holds
#                content, rather than writing the largest manifests first (MD3)
#   mfsealedkeep an expiry keeps none of the content of the sealed snapshots it removes: its cleanup
#                reads their manifests after a compaction deleted their pages, which a writer that
#                keeps no page (fileio.catalog.decoded.budget 0) reads again, and leaves the
#                data files only they reach (MD1, MD6)
#   mfpurgekeep  a drop with purge keeps none of its sealed manifests' content: the purge reads
#                them after a compaction deleted the table's pages, and leaves the files only they
#                reach (MD1, MD6)
#   mftxnkeep    as mfsealedkeep, for an expiry in a catalog transaction, whose cleanup runs once
#                the transaction commits (MD1, MD6)
#   mftxnforget  a catalog transaction that lands keeps holding the manifests its producers wrote:
#                once another writer writes them to their files (a commit moving the table to a
#                metadata file), the catalog takes them for manifests not written yet, and its
#                purge of the table leaves their files (MD5)
#   mfcommitforget a table's commit that lands keeps holding the manifests it inlined: once another
#                writer's commit, landing just after it, writes them to their files (moving the
#                table to a metadata file), the catalog takes them for manifests not written yet,
#                and its purge of the table leaves their files (MD5)
#   mfbudgetnowrite a commit past its writer's budget exports the table's oldest manifests
#                without writing their files: their entries name files that are not there (MD4,
#                MI2)
#   mfbudgetkeep replay keeps the content an export drops: the table's pool passes its writer's
#                budget (MD4)
#   mfdropspec   what a commit dropped regenerates with the table's newest schemas and specs, which
#                the commit may have removed (an expiry's cleanExpiredMetadata): its cleanup reads
#                no file, and leaves the data files only those manifests reach (MD1)
#   mfevictkeep  a commit that moves its table to a metadata file keeps nothing of what its base
#                pooled: its cleanup leaves the files only the manifests it dropped reach (MD1)
#   mfschemagone a merge pools a manifest whose content's schema the table removed since its writer
#                read it: no read regenerates it, and it has no file (MI2)
#   mfcounter    replay takes a record that numbers a new schema or spec at or below its table's
#                last assigned id, or lowers it (SPEC_TM.md "Schema and spec id counters"): no
#                writer sends one, so no fuzzer reaches it; the crafted records of
#                TestCatalogRegressions$AnIdAnExpiryRemoved catch it (MI3)
#   mfcounterlost replay's table forgets its last schema id as a record's head updates apply,
#                keeping only the highest id it has: once an expiry removes the highest schema,
#                the next takes its id, and content written with the removed one regenerates
#                with the other's header (MI3); the native replay's check against the builder
#                sees the counter go, at the removal
[ -n "${SNAPSHOT_BLOCK:-}" ] || { SNAPSHOT_BLOCK=2; SNAPSHOT_WINDOW=1; }
MANIFEST_CONTENT=${MANIFEST_CONTENT:-true}
MUTANTS="mfbuffers mfflushlate mfnoexport mflistfiles mfnoschema mfpaged mfpageone mfheader mfretired mfdropall mfevictfirst mfsealedkeep mfpurgekeep mftxnkeep mftxnforget mfcommitforget mfbudgetnowrite mfbudgetkeep mfdropspec mfevictkeep mfschemagone mfcounter mfcounterlost"
EQUIVALENT=""
ORACLES=TestCatalogFaultProperties,TestCatalogRaceProperties,TestInlineDifferentialProperties,TestInlineManifestContent,TestCatalogRegressions\$AnIdAnExpiryRemoved

prepare() {
  tries $1/$T/TestCatalogFaultProperties.java each 1500
  tries $1/$T/TestCatalogRaceProperties.java 20000 1000
  tries $1/$T/TestInlineDifferentialProperties.java 600 600
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a load drops every buffered manifest, landed or not
    mfbuffers) mutate $M/InlineManifests.java "        files.keySet().removeIf(pooled);" \
      "        files.clear();" ;;
    # the largest content leaves the update, and its manifest is never written
    mfflushlate) mutate $M/LogCatalog.java \
      "      inline.manifestContent.flush(manifest.path(), tableIO.delegate());" "" ;;
    # a pointer table's lists name manifests whose content stays in the catalog
    mfnoexport) mutate $M/LogCatalog.java \
      "      writeHeldManifests(inlineSnapshots, InlineManifests.Counts.EXPORTED_POINTER);" "" ;;
    # a list file names held manifests
    mflistfiles) mutate $M/LogCatalog.java "    private void writeManifestsOfListFiles(SnapshotChange change) {
      if (!tableIO.servesContent()) {" "    private void writeManifestsOfListFiles(SnapshotChange change) {
      if (true) {" ;;
    # a schema removal leaves its manifests unregenerable
    mfnoschema) mutate $M/LogCatalog.java "    private void writeManifestsOfRemovedSchemas(TableMetadata base, TableMetadata metadata) {
      if (base == null) {" "    private void writeManifestsOfRemovedSchemas(TableMetadata base, TableMetadata metadata) {
      if (true) {" ;;
    # no page is indexed as holding a manifest
    mfpaged) mutate $M/PagedManifests.java "          held.add(manifest.path());" "" ;;
    # a path whose page goes is forgotten, though another page indexed holds it
    mfpageone) mutate $M/PagedManifests.java "      if (!gone.contains(entry.getKey())) {" \
      "      if (false) {" ;;
    # headers from the newest schema
    mfheader) mutate $M/InlineMetadataFileIO.java \
      "      Schema schema = schemas.get(held.content.schemaId());" \
      "      Schema schema = schemas.get(java.util.Collections.max(schemas.keySet()));" ;;
    # dropped content is forgotten at once
    mfretired) mutate $M/LogCatalog.java "        tableIO.droppedContent(dropped);" "" ;;
    # any load replaces the commit's dropped content
    mfdropall) mutate $M/LogCatalog.java "      if (ownCommit) {
        // what left the pool" "      if (true) {
        // what left the pool" ;;
    # the record's bound evicts with content still inline
    mfevictfirst) mutate $M/CatalogLog.java "      if (mutation.shedLargest()) {" \
      "      if (false && mutation.shedLargest()) {" ;;
    # an expiry's commit keeps nothing of its sealed snapshots' content
    mfsealedkeep) mutate $M/LogCatalog.java "        retire(read.state(), removing, base);" "" ;;
    # a purge keeps nothing of its sealed manifests' content
    mfpurgekeep) mutate $M/LogCatalog.java \
      "      ops.keepSealedContent(); // and their manifests' content, which the purge reads" "" ;;
    # a catalog transaction's commit keeps nothing of its expiries' sealed content
    mftxnkeep) mutate $M/LogCatalog.java "    retiring.forEach((tblId, retired) ->
        inlineSnapshots.pagedManifests(tblId, log.pages()).retire(retired.content, retired.left));" "" ;;
    # a catalog transaction's producers' manifests stay held once it lands
    mftxnforget) mutate $M/LogCatalog.java "    forgetLanded(landed.state(), commit);" "" ;;
    # a table's commit's inlined manifests stay held once it ends
    mfcommitforget) mutate $M/LogCatalog.java "        producers.forget(inlining);" "" ;;
    # an export's files are never written
    mfbudgetnowrite) mutate $M/LogCatalog.java \
      "            InlineManifests.Buffers.write(file.getKey(), file.getValue(), tableIO.delegate());" "" ;;
    # dropped content regenerates with the newest version's schemas and specs
    mfdropspec) mutate $M/InlineMetadataFileIO.java \
      "        file = droppedContext.regenerate(dropped);" "        file = pool.regenerate(dropped);" ;;
    # an eviction keeps nothing of what its base pooled
    mfevictkeep) mutate $M/LogCatalog.java \
      "        tableIO.droppedContent(evicted ? tableIO.lastPooled() : Map.of());" \
      "        tableIO.droppedContent(Map.of());" ;;
    # a merge pools content whose schema is gone
    mfschemagone) mutate $M/Landing.java \
      "        if (content != null && table.schema(content.schemaId()) == null) {" \
      "        if (false && content != null && table.schema(content.schemaId()) == null) {" ;;
    # replay takes a record that renumbers a schema or spec, or lowers a counter
    mfcounter) mutate $M/ProtoCodec.java "      checkIdCounters(builder);" "" ;;
    # replay's table keeps only its highest schema id as its last
    mfcounterlost) mutate $M/TableFields.java "        head.lastSchemaId()," \
      "        java.util.Collections.max(head.schemasById().keySet())," ;;
    # replay ignores exports
    mfbudgetkeep) mutate $M/CatalogState.java \
      "        if (entry != null && InlineManifests.contentOf(entry) != null) {" \
      "        if (false && entry != null && InlineManifests.contentOf(entry) != null) {" ;;
  esac
}
