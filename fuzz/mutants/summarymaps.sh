# Calibration of snapshot summaries as a replica keeps them (SummaryMap, docs/CLIENT_MEMORY.md
# "Snapshot summaries") and as a snapshot block writes them (SummaryBlock, structural format 3):
# a row of a decoded block's shape's columns, or a summary of its own for a snapshot a record adds,
# each a Map that reads as the ImmutableMap of its entries. rowfirst reads a row's integers from
# its block's first snapshot; packedlongrank gives a block's encode a summary of its own's longs by
# key index, and fastcolumn a held summary's long of the next key; intsoftext types text with a
# leading zero or a minus zero as an integer, which reads back as other text; keysbysize gives
# summaries the interned keys of any summary with as many; repeatbylength shares a decoded string
# column's value with the one before it whenever their lengths match ("append", "delete");
# deltaasvalue reads a delta column's deltas as its values; dictshift reads an integer
# dictionary's indices one low; sameshapealways gives every snapshot of a block the first one's
# shape; oneastext writes a snapshot alone (a sealed block's leaf, a table of one snapshot) with
# its integers as text, which a read refuses. writeraw, deltaoverraw, dictovertext and intastext
# are writers that choose a form other than the one of fewest bytes, and nocanon a read that takes
# any form of an integer column, which only TestSummaryBlock's refusals catch. TableScript's
# CHECKPOINT_APPEND writes integer-looking text (ENTRY_TEXTS), so the delta and differential
# properties reach intsoftext.
MUTANTS="rowfirst packedlongrank fastcolumn intsoftext keysbysize repeatbylength deltaasvalue dictshift sameshapealways oneastext writeraw deltaoverraw dictovertext intastext nocanon"
EQUIVALENT=""
ORACLES=TestSummaryMap,TestSummaryBlock,TestStructuralInlineMetadataCodec,TestSerializableInlineTable,TestInlineDeltaProperties,TestInlineDifferentialProperties,TestLocalCatalog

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
    # a block's encode reads a held summary's long of the next key
    fastcolumn) mutate $M/SummaryBlock.java "          heldAt = heldKeys.indexOf(key);" "          heldAt = Math.min(heldKeys.indexOf(key) + 1, heldKeys.names.length - 1);" ;;
    # text with a leading zero, or a minus zero, is typed an integer
    intsoftext) mutate $M/SummaryMap.java "      return n == 1; // \"0\" alone: \"-0\" and \"007\" do not read back" "      return n == 1 || n > start + 1 || start == 1;" ;;
    # summaries share the keys of any interned summary with as many
    keysbysize) mutate $M/SummaryMap.java "      Keys keys = MADE.get(Arrays.asList(names));" "      Keys keys = MADE.values().stream()
          .filter(made -> made.names.length == names.length).findFirst().orElse(null);" ;;
    # a decoded string column shares the value before whenever the lengths match
    repeatbylength) mutate $M/StructuralInlineMetadataCodec.java "        if (len == previousLength
            && java.util.Arrays.equals(buf, pos, pos + len, buf, previous, previous + len)) {" "        if (len == previousLength) {" ;;
    # a delta column's deltas are read as its values
    deltaasvalue) mutate $M/SummaryBlock.java "        previous += c.readSignedVarint();" "        previous = c.readSignedVarint();" ;;
    # an integer dictionary's indices are read one low
    dictshift) mutate $M/SummaryBlock.java "        values[i] = dictionary[indices[i]];" "        values[i] = dictionary[Math.max(0, indices[i] - 1)];" ;;
    # every snapshot of a block takes the first one's shape
    sameshapealways) mutate $M/SummaryBlock.java "      if (i > 0 && sameKeys(s, snaps.get(i - 1))) {" "      if (i > 0) {" ;;
    # a snapshot alone writes its integers as text
    oneastext) mutate $M/SummaryBlock.java "      if (texts[i] != null && SummaryMap.integral(texts[i])) {" "      if (false) {" ;;
    # a writer writes integers raw, whatever form is fewer bytes
    writeraw) mutate $M/SummaryBlock.java "      int form = plan.form;
      if (form == INT_DICT) {" "      int form = INT_RAW;
      if (form == INT_DICT) {" ;;
    # a writer writes deltas where raw is as few bytes
    deltaoverraw) mutate $M/SummaryBlock.java "      int form = plan.form;
      if (form == INT_DICT) {" "      int form = plan.form == INT_RAW ? INT_DELTA : plan.form;
      if (form == INT_DICT) {" ;;
    # a writer writes text as a dictionary where raw is as few bytes
    dictovertext) mutate $M/SummaryBlock.java "      int form = plan.form;
      if (form == TEXT_RAW) {" "      int form = TEXT_DICT;
      if (form == TEXT_RAW) {" ;;
    # a writer writes a column of integers as text
    intastext) mutate $M/SummaryBlock.java "      return integral ? writeInts(out) : writeTexts(out);" "      return writeTexts(out);" ;;
    # a read takes a column in any form
    nocanon) mutate $M/SummaryBlock.java "        check(new IntForm(ints[k], columnSize[k]).form == forms[k]," "        check(true || new IntForm(ints[k], columnSize[k]).form == forms[k]," ;;
  esac
}
