# Calibration of property changes (docs/SPEC.md "Property Changes"; anchors as of the commits that
# made them), in each writer's form (fileio.catalog.property.merge). By key, a change of an entity's
# properties alone lands on a namespace, a view or an inline table changed since its writer read
# it, its keys after any change of them since, in log order; versioned, the default, only on the
# properties as its writer read them. Each mutant must fail an oracle. nsclear makes a namespace's property set drop the
# namespace's other keys (a merge that loses another writer's change); nsgone sets a property of a
# namespace dropped since. viewclear makes a view's property change drop the view's other keys;
# viewreverse applies a view's gathered changes newest first (one key's changes out of log order);
# viewnoidentity applies a view's change on a view renamed, or moved to a file and back, since its
# read; viewrenamekeepsidentity and viewmovekeepsidentity leave the view's identity_version where it
# was on a rename and on a move between a file and inline. tablepropsnotable lets a table's change
# of its properties alone land past a rename (the table itself unread), tablemetricsnoschema past a
# schema change though it sets a column's metrics mode (Iceberg's update checks those against the
# schema), and lmpreadsnothing lets one land past anything under lamport-minus-properties. The
# versioned form's: nsversionignored lets a versioned namespace property change land on properties
# changed since its read; nsnobump leaves the namespace's properties version where it was on a
# set; viewversionedmerges lets a versioned view property change land on a view changed since,
# as one by key; tableversionedbykey judges a versioned change of an inline table's properties alone
# by key under concern-vector and the encodings built on it, and lmpversionedbykey under
# lamport-minus-properties; versionedmetricsnoschema lets a versioned one that sets a column's
# metrics mode land past a schema change; writersendbykey makes a versioned writer send its table's
# changes by key, writerviewbykey its view's. The oracles: the regressions (TestCatalogRegressions'
# PropertyChangesOf*Racing, TestViewActions, TestProtoActions, TestPropertyMerge), the conflict
# matrix and the rebase oracle (an admitted record is what Iceberg's retry commits), N1 (a rejected
# action stays rejected), the multi-writer fuzzer (serial re-execution, its effects), the fault and
# race fuzzers through Iceberg's API.
MUTANTS="nsclear nsgone viewclear viewreverse viewnoidentity viewrenamekeepsidentity viewmovekeepsidentity tablepropsnotable tablemetricsnoschema lmpreadsnothing nsversionignored nsnobump viewversionedmerges tableversionedbykey lmpversionedbykey versionedmetricsnoschema writersendbykey writerviewbykey"
EQUIVALENT=""
ORACLES=TestCatalogRegressions,TestViewActions,TestProtoActions,TestPropertyMerge,TestConflictMatrix,TestRebaseProperties,TestVerifyStabilityProperties,TestMultiWriterProperties,TestCatalogFaultProperties,TestCatalogRaceProperties

prepare() {
  tries $1/$T/spec/TestVerifyStabilityProperties.java 1000
  tries $1/$T/spec/TestMultiWriterProperties.java 300 300 300 300 3000
  tries $1/$T/TestCatalogFaultProperties.java each 300
  tries $1/$T/TestCatalogRaceProperties.java each 300
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a namespace's property set drops its other keys
    nsclear) mutate $M/CatalogState.java "      properties(namespaceId).put(key, value);" \
      "      properties(namespaceId).clear();
      properties(namespaceId).put(key, value);" ;;
    # a namespace's property change applies to a namespace dropped since
    nsgone) mutate $M/ProtoCodec.java \
      "    return builder.namespaceEntry(nsId) != null ? null : \"namespace: gone\";" \
      "    return null;" ;;
    # a view's property change drops its other keys
    viewclear) mutate $M/ViewPropertyChange.java "    return ViewMetadata.buildFrom(metadata)
        .setProperties(updated)" "    return ViewMetadata.buildFrom(metadata)
        .removeProperties(new java.util.HashSet<>(metadata.properties().keySet()))
        .setProperties(updated)" ;;
    # a view's gathered changes apply newest first
    viewreverse) mutate $M/CatalogState.java "      changes.add(change);
      if (changes.size() >= ViewPropertyChange.DEFERRED) {" "      changes.add(0, change);
      if (changes.size() >= ViewPropertyChange.DEFERRED) {" ;;
    # a view's property change applies whatever became of its name and form
    viewnoidentity) mutate $M/ProtoCodec.java "      if (entry.identityVersion > version) {" \
      "      if (false && entry.identityVersion > version) {" ;;
    # a rename leaves the view's identity version where it was
    viewrenamekeepsidentity) mutate $M/CatalogState.java "              newVersion, List.of())
          : new ViewEntry(newNamespaceId, newName, newVersion, metadataLocation, baseMetadata,
              codec, newVersion, pending);" "              identityVersion, List.of())
          : new ViewEntry(newNamespaceId, newName, newVersion, metadataLocation, baseMetadata,
              codec, identityVersion, pending);" ;;
    # a move between a file and inline leaves the view's identity version where it was
    viewmovekeepsidentity) mutate $M/CatalogState.java "        int identity = old.isInline() == (metadata.inline() != null)
            ? old.identityVersion : newVersion;" "        int identity = old.identityVersion;" ;;
    # a table's change of its properties alone does not read the table (a rename)
    tablepropsnotable) mutate $M/ConcernVectorEncoding.java \
      "    Witness witness = Witness.of(base).concern(TableChange.Concern.TABLE);
    if (change.setsMetricsModes()) {" "    Witness witness = Witness.of(base);
    if (change.setsMetricsModes()) {" ;;
    # one by key that sets a column's metrics mode does not read the schema
    tablemetricsnoschema) mutate $M/ConcernVectorEncoding.java "    if (change.setsMetricsModes()) {
      witness.concern(TableChange.Concern.SCHEMA);" "    if (false) {
      witness.concern(TableChange.Concern.SCHEMA);" ;;
    # under lamport-minus-properties, one by key reads nothing
    lmpreadsnothing) mutate $M/LamportMinusPropertiesEncoding.java \
      "      return null; // a versioned property change, or one with more, conflicts with any change
    }
    return Witness.of(base).concern(REST);" \
      "      return null; // a versioned property change, or one with more, conflicts with any change
    }
    if (change.onlyProperties()) {
      return Witness.of(base);
    }
    return Witness.of(base).concern(REST);" ;;
    # a versioned namespace property change lands on properties changed since its read
    nsversionignored) mutate $M/ProtoCodec.java "    checkNotAhead(\"namespace\", \"properties version\", current, read);
    return \"namespace: properties\";" "    checkNotAhead(\"namespace\", \"properties version\", current, read);
    return null;" ;;
    # a property set leaves the namespace's properties version where it was
    nsnobump) mutate $M/ProtoCodec.java "      builder.setNamespaceProperty(namespaceId, key, value);
      builder.bumpNamespacePropertiesVersion(namespaceId);" \
      "      builder.setNamespaceProperty(namespaceId, key, value);" ;;
    # a versioned view property change lands on a view changed since, as one by key
    viewversionedmerges) mutate $M/ProtoCodec.java "      if (!mergeProperties && entry.version != version) {" \
      "      if (false && entry.version != version) {" ;;
    # a versioned change of an inline table's properties alone is judged by key
    tableversionedbykey) mutate $M/ConcernVectorEncoding.java "    if (change.byKey()) {
      return propertiesAlone(base, change);" "    if (change.byKey() || change.onlyProperties()) {
      return propertiesAlone(base, change);" ;;
    # ... and under lamport-minus-properties
    lmpversionedbykey) mutate $M/LamportMinusPropertiesEncoding.java \
      "    if (change.concerns.contains(TableChange.Concern.PROPERTIES) && !change.byKey()) {" \
      "    if (change.concerns.contains(TableChange.Concern.PROPERTIES) && !change.byKey()
        && !change.onlyProperties()) {" ;;
    # a versioned one that sets a column's metrics mode does not read the schema
    versionedmetricsnoschema) mutate $M/ConcernVectorEncoding.java "      if (change.setsMetricsModes()) {
        witness.concern(TableChange.Concern.SCHEMA);" "      if (false) {
        witness.concern(TableChange.Concern.SCHEMA);" ;;
    # a versioned writer sends its table's changes of properties alone by key
    writersendbykey) mutate $M/LogCatalog.java \
      "            if (propertyMerge && org.apache.iceberg.io.TableChange.propertiesAlone(delta)) {" \
      "            if (org.apache.iceberg.io.TableChange.propertiesAlone(delta)) {" ;;
    # ... and its view's
    writerviewbykey) mutate $M/CatalogMutation.java \
      "          entry.getValue().getKey(), entry.getValue().getValue(), propertyMerge));" \
      "          entry.getValue().getKey(), entry.getValue().getValue(), true));" ;;
  esac
}
