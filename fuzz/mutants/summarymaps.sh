# Calibration of snapshot summaries as a replica keeps them (SummaryMap, docs/CLIENT_MEMORY.md
# "Snapshot summaries"): a row of a decoded block's columns, or a summary of its own for a
# snapshot a record adds, each a Map that reads as the ImmutableMap of its entries. rowfirst reads
# a row's integers from the block's first snapshot; packedlongrank and fastcolumn give a block's
# encode another column's integers (a summary of its own's longs by key index, a plan's column
# index for the summary's), which encodes a table unlike the map it held (I11); intsoftext types
# text with a leading zero or a minus zero as an integer, which reads back as other text;
# keysbysize gives summaries the interned keys of any summary with as many; repeatbylength shares
# a decoded string column's value with the one before it whenever their lengths match ("append",
# "delete"). TableScript's CHECKPOINT_APPEND writes integer-looking text (ENTRY_TEXTS), so the
# delta and differential properties reach intsoftext.
MUTANTS="rowfirst packedlongrank fastcolumn intsoftext keysbysize repeatbylength"
EQUIVALENT=""
ORACLES=TestSummaryMap,TestStructuralInlineMetadataCodec,TestSerializableInlineTable,TestInlineDeltaProperties,TestInlineDifferentialProperties,TestLocalCatalog

prepare() {
  tries $1/$T/TestInlineDeltaProperties.java each 400
  tries $1/$T/TestInlineDifferentialProperties.java each 200
}

mutant() { # name main-dir test-dir
  local M=$2
  case $1 in
    # a row of a block reads its integers from the block's first snapshot
    rowfirst) mutate $M/SummaryMap.java "      return column != null ? Long.toString(column[row]) : columns.strings[k][row];" "      return column != null ? Long.toString(column[0]) : columns.strings[k][row];" ;;
    # a summary of its own gives the long at the key's index, not its rank among the longs
    packedlongrank) mutate $M/SummaryMap.java "      return ints[k - Long.bitCount(texts & ((1L << k) - 1))];" "      return ints[Math.min(k, ints.length - 1)];" ;;
    # a block's encode reads a held summary's longs at the plan's column index, which counts the
    # operation
    fastcolumn) mutate $M/StructuralInlineMetadataCodec.java "          int at = map.keys().indexOf(key);" "          int at = Math.min(ki, map.size() - 1);" ;;
    # text with a leading zero, or a minus zero, is typed an integer
    intsoftext) mutate $M/SummaryMap.java "      return n == 1; // \"0\" alone: \"-0\" and \"007\" do not read back" "      return n == 1 || n > start + 1 || start == 1;" ;;
    # summaries share the keys of any interned summary with as many
    keysbysize) mutate $M/SummaryMap.java "      Keys keys = MADE.get(Arrays.asList(names));" "      Keys keys = MADE.values().stream()
          .filter(made -> made.names.length == names.length).findFirst().orElse(null);" ;;
    # a decoded string column shares the value before whenever the lengths match
    repeatbylength) mutate $M/StructuralInlineMetadataCodec.java "        if (len == previousLength
            && java.util.Arrays.equals(buf, pos, pos + len, buf, previous, previous + len)) {" "        if (len == previousLength) {" ;;
  esac
}
