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
# TestProtoActions' conflict matrix and explanations), and the fault fuzzer's progress rule, which
# lets a catalog transaction's rejection stand only if the reason it names is a counter of a
# namespace its record conditions on that moved since the read its commit staged on: it should
# fail propsreadchildren (a property change rejected "namespace: properties", its properties
# unchanged), as round p59-r0's faultyStorageNeverMisreportsACommit failed the single version at
# tries 1,088 and 1,444 (faultB1.1, faultB1.2), and propsmisnamed (a property change's rejection
# naming a counter that did not move). Locally (2026-12-07) the regressions catch each mutant and
# fail nothing unmutated: propsnobump, propsunencoded, propsstagedstale and propsmisnamed in
# APropertyChangeOfANamespaceAnotherWriterCreatesIn (and others), propsreadchildren there and in
# many others, propsbumpchildren in TestProtoActions' removeNsPropertyVsNamespaceChildren_compose
# and removeNsPropertyVsDropNs_compose alone, propsmisnamed also in TestProtoActions'
# propertyChangesSayWhetherTheNamespacesPropertiesMoved. The fault fuzzer caught neither
# propsreadchildren nor propsmisnamed in 3,000 tries of faultyStorageNeverMisreportsACommit (its
# progress rule took one rejection, "namespace: version", for its counter's move), and failed
# nothing unmutated in 3,000: hence 5,000 here, which a round on havoc should confirm. It cannot
# see propsnobump, propsbumpchildren or propsunencoded: their records fail, or land, only as the
# counters they move say.
MUTANTS="propsnobump propsreadchildren propsbumpchildren propsunencoded propsstagedstale propsmisnamed"
EQUIVALENT=""
ORACLES=TestProtoActions,TestCatalogRegressions,TestCatalogFaultProperties

prepare() {
  # 5,000 of the property whose namespace failures came first in round p59-r0 (1,088 and 1,444)
  tries $1/$T/TestCatalogFaultProperties.java 1 5000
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
