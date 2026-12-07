# Calibration of a namespace's two counters (its children's version and its properties' version,
# catalog.proto's Namespace.version and properties_version; anchors as of the commit that added
# them): each mutant must fail an oracle. propsnobump leaves a property set's apply without its
# bump, so two property changes staged on one read both apply; propsreadchildren has property
# changes read, and transactions stage them on, the children's version (the single version the
# counters replaced, but for the bump), so a property change fails past a table created in its
# namespace; propsbumpchildren has a property removal move the children's version too, so a create
# or a namespace drop staged before it fails; propsunencoded leaves properties_version out of a
# checkpoint; propsstagedstale stages a transaction's property change a version behind the one it
# read; propsmisnamed names a property change's rejection by the children's version ("namespace:
# version"). The oracles: the regressions (TestCatalogRegressions'
# APropertyChangeOfANamespaceAnotherWriterCreatesIn and CreatesThatKeepLosingToSiblings,
# TestProtoActions' conflict matrix and explanations), and the fault fuzzer. Locally (2026-12-07,
# again after Bug 177's stagings again) the regressions catch each mutant and fail nothing
# unmutated: propsnobump, propsunencoded, propsstagedstale and propsmisnamed in
# APropertyChangeOfANamespaceAnotherWriterCreatesIn (and others), propsreadchildren there and in
# many others, propsbumpchildren in TestProtoActions' removeNsPropertyVsNamespaceChildren_compose
# and removeNsPropertyVsDropNs_compose alone, propsmisnamed also in TestProtoActions'
# propertyChangesSayWhetherTheNamespacesPropertiesMoved. A catalog transaction's property changes
# and drops read nothing, and a record rejected on their counters alone is staged again on the
# read it was rejected on (LogCatalog.commitTransactionOn), so no progress rule sees a mutant that
# moves which counter it reads or names; the fault fuzzer's attribution oracle does (the reason a
# record staged again was rejected for must be a counter of a namespace it conditions on that
# moved between the read it was first staged on and that one), on its stale commits' property
# changes raced by another property or a view created in the namespace: at its default tries
# (unmutated clean), propsreadchildren fails catalogMatchesModel at try 8, propsmisnamed
# faultyStorageNeverMisreportsACommit at 26 and catalogMatchesModel at 58. Not propsnobump,
# propsbumpchildren or propsunencoded, whose records fail, or land, only as the counters they
# move say; nor the race fuzzer, whose transaction that fails is a failure it may have.
MUTANTS="propsnobump propsreadchildren propsbumpchildren propsunencoded propsstagedstale propsmisnamed"
EQUIVALENT=""
ORACLES=TestProtoActions,TestCatalogRegressions,TestCatalogFaultProperties

prepare() {
  # 1,000: propsmisnamed fails catalogMatchesModel at try 58 (C8: ten times the margin)
  tries $1/$T/TestCatalogFaultProperties.java each 1000
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a property set leaves its namespace's properties version where it was
    propsnobump) mutate $M/ProtoCodec.java "      builder.setNamespaceProperty(namespaceId, key, value);
      builder.bumpNamespacePropertiesVersion(namespaceId);" "      builder.setNamespaceProperty(namespaceId, key, value);" ;;
    # property changes are checked against, and staged on, the namespace's children's version
    propsreadchildren)
      mutate $M/ProtoCodec.java "    int current = builder.namespacePropertiesVersion(nsId);" \
        "    int current = builder.namespaceVersion(nsId);" &&
      mutate $M/CatalogMutation.java "          int version = original.namespacePropertiesVersion(nsId);" \
        "          int version = original.namespaceVersion(nsId);" ;;
    # a property's removal moves the namespace's children's version too
    propsbumpchildren) mutate $M/ProtoCodec.java "      builder.removeNamespaceProperty(namespaceId, key);
      builder.bumpNamespacePropertiesVersion(namespaceId);" "      builder.removeNamespaceProperty(namespaceId, key);
      builder.bumpNamespacePropertiesVersion(namespaceId);
      builder.bumpNamespaceVersion(namespaceId);" ;;
    # a checkpoint leaves out a namespace's properties version
    propsunencoded) mutate $M/ProtoCodec.java "    if (entry.propertiesVersion != 0) {
      // absent while no property of the namespace was set or removed
      writeVarint(out, NS_PROPERTIES_VERSION, entry.propertiesVersion);
    }" "" ;;
    # a transaction's property change is staged a version behind its read's properties version
    propsstagedstale) mutate $M/CatalogMutation.java \
      "          int version = original.namespacePropertiesVersion(nsId);" \
      "          int version = Math.max(0, original.namespacePropertiesVersion(nsId) - 1);" ;;
    # a property change's rejection names the namespace's children's version
    propsmisnamed) mutate $M/ProtoCodec.java "    return \"namespace: properties\";" \
      "    return \"namespace: version\";" ;;
  esac
}
