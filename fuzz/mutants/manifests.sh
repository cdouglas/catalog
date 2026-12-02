# Calibration of inline manifests (docs/INLINE_MANIFESTS.md; anchors as of branch inline-manifests,
# 2026-12-01, with its counts): each mutant breaks MI2 (every manifest a retained snapshot names
# resolves) or MI3 (a regenerated manifest is its writer's file), and must fail an oracle. Run it with
# MANIFEST_CONTENT=true, so the differential property's inline catalogs hold content too (the fault
# and race fuzzers draw it per writer), and at SNAPSHOT_BLOCK=2 SNAPSHOT_WINDOW=1, so sealed pages
# carry content (mfpaged needs them).
#   mfbuffers    a load forgets every manifest a producer wrote, also those of commits that have
#                not landed: Iceberg's retry after a conflict names one nothing holds (MD5)
#   mfflushlate  a record past the update size takes a manifest's content out without writing its
#                file (MD3)
#   mfnoexport   an eviction or non-purge drop writes its list files and metadata file, and no
#                held manifest (MD7)
#   mflistfiles  a commit whose new snapshot has a list file (a writer that keeps lists in files)
#                writes none of the held manifests it names (MD7)
#   mfnoschema   a commit removing schemas writes none of their manifests first (MD9)
#   mfpaged      a page's content is not kept: a sealed snapshot's manifests have nothing to serve
#                them (MD6)
#   mfheader     the FileIO regenerates a manifest's header from the table's newest schema, not the
#                one it was written with (MI3: what it serves and writes out is not the writer's file)
#   mfretired    the content a commit drops from the pool is not kept: an expiry's cleanup cannot
#                read the manifests it removed, and leaves the data files only they reach (MD1)
#   mfdropall    every load, not only the commit's own, replaces what the table's FileIO serves of
#                the content its commit dropped: the refresh an expiry's cleanup starts with
#                forgets the manifests it removed (MD1)
#   mfevictfirst a record past the log's bound evicts a table while an update in it holds
#                content, rather than writing the largest manifests first (MD3)
MUTANTS="mfbuffers mfflushlate mfnoexport mflistfiles mfnoschema mfpaged mfheader mfretired mfdropall mfevictfirst"
EQUIVALENT=""
ORACLES=TestCatalogFaultProperties,TestCatalogRaceProperties,TestInlineDifferentialProperties,TestInlineManifestContent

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
    # pages' content is dropped as read
    mfpaged) mutate $M/LogCatalog.java "                paged.putIfAbsent(manifest.path(), content);" "" ;;
    # headers from the newest schema
    mfheader) mutate $M/InlineMetadataFileIO.java \
      "      Schema schema = schemas.get(held.content.schemaId());" \
      "      Schema schema = schemas.get(java.util.Collections.max(schemas.keySet()));" ;;
    # dropped content is forgotten at once
    mfretired) mutate $M/LogCatalog.java "        tableIO.droppedContent(dropped);" "" ;;
    # any load replaces the commit's dropped content
    mfdropall) mutate $M/LogCatalog.java "      if (ownCommit) {
        Map<String, InlineMetadataFileIO.Held> dropped" "      if (true) {
        Map<String, InlineMetadataFileIO.Held> dropped" ;;
    # the record's bound evicts with content still inline
    mfevictfirst) mutate $M/CatalogLog.java "      if (mutation.shedLargest()) {" \
      "      if (false && mutation.shedLargest()) {" ;;
  esac
}
