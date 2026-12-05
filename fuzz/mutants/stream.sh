# Calibration of the stream log (docs/KAFKA_LOG.md): each mutant breaks one of StreamLog's rules,
# and must fail an oracle: the commit-protocol fuzzer on the in-memory stream
# (TestStreamCommitProtocol: one to three instances, each with its own trim lag and stale catalog
# object; faults on the stream, the catalog object and the pages) or the log's own tests
# (TestStreamLog). trimpast trims by the lag alone, past the newest checkpoint (P5); skipgap takes
# a fetch whose offsets skip (K4); overnewer stores a checkpoint over a newer one; shortthrough
# stops a read through a write before its record; trimmedskip reads on from the stream's start
# after a positional read's tail was trimmed, as a consumer with auto.offset.reset earliest would;
# noidcheck takes a stream created again for the log's own (K10); creationleak keeps the stream a
# losing creator made; writtenstream creates a log in a stream someone wrote to. The read through a
# write that ignores a checkpoint past its record is equivalent and not in the set: the runtime
# finds the record missing from the view, an unknown outcome, as the TrimmedException is.
# Locally at 2,000 tries (2026-12-04) all eight are caught: trimpast (try 295), overnewer (756),
# skipgap (14) and trimmedskip (3) by the fuzzer, the first two as a log it can no longer read;
# skipgap also by TestStreamLog, and shortthrough, noidcheck, creationleak and writtenstream by
# TestStreamLog alone. shortthrough turns a read through a write after a lagging fetch into an
# unknown outcome, which the fuzzer takes for the fault's (a stale read): its own test makes the
# read wait for the record.
MUTANTS="trimpast skipgap overnewer shortthrough trimmedskip noidcheck creationleak writtenstream"
EQUIVALENT=""
ORACLES=TestStreamCommitProtocol,TestStreamLog

SL=intentlog-fileio/src/main/java/org/intentlog/fileio/StreamLog.java

prepare() {
  tries $1/intentlog-fileio/src/test/java/org/intentlog/fileio/TestStreamCommitProtocol.java 20000
}

mutant() { # name main-dir test-dir (the catalog's; these mutants are intentlog's)
  case $1 in
    trimpast) mutate $SL "    long before = Math.min(t.offset, lagged);" "    long before = lagged;" ;;
    skipgap) mutate $SL "        if (r.offset() != expected) {" "        if (false) {" \
      && mutate $SL "      if (f.next() != expected) {" "      if (false) {" ;;
    overnewer) mutate $SL "      if (c.through() > t.offset) {
        return; // a newer checkpoint covers more
      }" "      if (false) {
        return; // a newer checkpoint covers more
      }" ;;
    shortthrough) mutate $SL "      if (through < 0 ? caughtUp : next > through && caughtUp) {" "      if (through < 0 ? caughtUp : next >= through && caughtUp) {" ;;
    trimmedskip) mutate $SL "    } catch (RecordStreams.Trimmed e) {
      return read(); // the records after since are gone: a whole view, to replay afresh
    }" "    } catch (RecordStreams.Trimmed e) {
      Took took = fetch(c, e.startOffset(), -1L, Duration.ZERO);
      return view(c, false, s.offset, s.bytes, took);
    }" ;;
    noidcheck) mutate $SL "    if (!Arrays.equals(d.id(), c.stream().id())) {" "    if (false) {" \
      && mutate $SL "      if (f.highWatermark() < next) {" "      if (false) {" ;;
    creationleak) mutate $SL "      if (made && !given) {" "      if (false) {" ;;
    writtenstream) mutate $SL "    if (store.endOffset(name) != 0L) {" "    if (false) {" ;;
  esac
}
