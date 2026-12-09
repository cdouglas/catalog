# Calibration of the segmented log (docs/LOG_SEGMENTS.md "Invariants"): each mutant puts back one
# of the mistakes in SegmentedLog, and must fail an oracle: the commit-protocol fuzzer on the
# in-memory stores (TestSegmentedCommitProtocol: one to three instances, faults on both stores,
# small limits, copies, sweeps at TTL 0, another log at the same prefix) or the log's regressions
# (TestSegmentedLog). The model's catalogseal, limitatnext and sealcount have no Java to mutate:
# no catalog record states an end, an Install sets only its own segment's limit, and a seal frame
# carries no count. nested is replay's refusal of a provider record in a view (TestReplay). Six
# are the Java's own: fastvoid, the read through an append that skips its read when the reply
# puts the copy at the kept view's end, past its segment's limit; lastcopy, the read through
# deciding by the last copy the log holds rather than the first; dropretired, a checkpoint
# dropping a Retired entry past its TTL without deleting its segment (a leak where the sweep
# can't list); nolocation, an entry's location ignored for a name under the prefix (only a
# migration writes one); creationleak, a creator that lost keeping its segment 0, under a log id
# no sweep lists (a leak); and kbound, a writer sizing its largest record by its own K, not the
# store's block limit (Bug 115 (segment that cannot end): the fuzzer's instances share one K).
# retireendless puts back Bug 158 (retired segment lost its end): a checkpoint that cannot learn a
# segment's end retires it without one (SG11). The fix's other half, an end the walk passed kept
# though the walk failed in a later segment, only saves an attempt: the checkpoint's next attempt
# finds the end the failed walk recorded, so its mutant is equivalent and not in the set.
# shortvoid is the model's switch of that name (the 2026-11-17 review's F3): the read through an
# append takes a walk that read short of its copy's segment, before any end, for void; caught
# locally (2026-11-20) by the fuzzer at try 47 of 2,000: a commit rejected EXHAUSTED, applied.
# fastvoid is equivalent (2026-11-15, 2,000 tries locally): an append whose reply puts it past the
# limit is void with no read and never in a receipt, and a receipt whose store can't say the index
# has none for the fast path to match. Locally at 2,000 tries (2026-11-17) the other thirteen are
# caught: nolocation, creationleak and kbound by TestSegmentedLog, dropretired (the fuzzer too
# since 2026-12-10, locally), sweepothers and overlimit by both, and the rest by the fuzzer. retireendless is caught by TestSegmentedLog
# (2026-12-01, locally). gccopy puts back Bug 164 (GC record copied, applied twice): an append near
# its segment's end copies a GC record too, which applies again at its copy once the segment ended
# (SG9); TestSegmentedLog catches it, and the fuzzer found it once in a million tries (soak p42-s-1).
# The compaction's reads of the catalog object (LOG_SEGMENTS.md "Compaction, retirement and the
# sweep"): a checkpoint built from the object a log holds, unread, and conditioned on that version;
# a trim that sweeps from the object held where its checkpoint covers the trim. ckheldlive sends
# the replace from the object held conditioned on the live version (a lost update of an Install or
# a checkpoint since: the fuzzer); sweepunlanded holds a checkpoint whose replace lost as written,
# and the trim's sweep acts on it (at a TTL of 0 it deletes segments the live object installs: the
# fuzzer); ckunguarded sends the replace from the object held whatever its log read of another
# writer's compaction (an upload for nothing: TestSegmentedLog's request counts); trimuncovered
# sweeps from the object held where its checkpoint does not cover the trim (TestSegmentedLog).
# The sweep's own read, after the trim's, has no mutant: it acts on the trim's object, held or read.
# ckheldlive and sweepunlanded are SegmentedLog.tla's switches of those names; the model's
# compactor already takes ckunguarded's and trimuncovered's paths, and holds.
# Locally (2026-12-08): sweepunlanded caught by the fuzzer at try 26 of 2,000 and trimuncovered at
# try 52 (a P5 failure), both also by TestSegmentedLog; ckheldlive by TestSegmentedLog (the Install
# its replace dropped) and by the fuzzer at try 85 of a 20,000-try run (SG4: two Installs of an
# ordinal), not in a run of 2,000; ckunguarded by TestSegmentedLog's request count alone.
MUTANTS="readahead voidack createonmissing sweepearly sweepinflight sweepothers sdkretry overlimit fastvoid lastcopy dropretired nolocation creationleak kbound shortvoid retireendless gccopy ckheldlive sweepunlanded ckunguarded trimuncovered"
EQUIVALENT="fastvoid"
ORACLES=TestSegmentedCommitProtocol,TestSegmentedLog

SL=intentlog-fileio/src/main/java/org/intentlog/fileio/SegmentedLog.java

prepare() {
  tries $1/intentlog-fileio/src/test/java/org/intentlog/fileio/TestSegmentedCommitProtocol.java 100000
}

mutant() { # name main-dir test-dir (the catalog's; these mutants are intentlog's)
  case $1 in
    # TLA+ readahead: a reader reads on past a segment that hasn't ended, when a later one is
    # installed
    readahead) mutate $SL "      if (!ended) {
        w.at = o;
        w.open = true;
        return w;
      }" "      if (!ended && c.seg(o + 1) == null) {
        w.at = o;
        w.open = true;
        return w;
      }" ;;
    # TLA+ voidack: the read through an append takes a copy past its segment's end for the record
    voidack) mutate $SL "        return VOID; // its segment ended before it" "        return acc.extend(new View(acc.tail, null, acc.tail.position, List.of(record)));" ;;
    # TLA+ createonmissing: a writer that finds its segment gone creates it and sends again
    createonmissing) mutate $SL "        // a stale catalog object: the segment was retired and swept. Never create it (SG4)." "        store.create(path(seg));
        if (Boolean.TRUE) {
          continue;
        }" ;;
    # TLA+ sweepearly: the sweep deletes segments the catalog object names
    sweepearly) mutate $SL "      if (ordinal >= 0 && ordinal <= newest && !named.contains(name)) {" "      if (ordinal >= 0 && ordinal <= newest) {" ;;
    # TLA+ sweepinflight: the sweep deletes unnamed blobs of any ordinal, an Install's in flight
    sweepinflight) mutate $SL "      if (ordinal >= 0 && ordinal <= newest && !named.contains(name)) {" "      if (ordinal >= 0 && !named.contains(name)) {" ;;
    # a checkpoint drops a Retired entry past its TTL without deleting its segment
    dropretired) mutate $SL "        if (!expired(old, now) || !deleteRetired(c, old, deleted)) {" "        if (!expired(old, now)) {" ;;
    # an entry's location ignored: the segment is looked for under the prefix
    nolocation) mutate $SL "    if (location.isEmpty()) {
      return path(prefix, logId, name);" "    if (true) {
      return path(prefix, logId, name);" ;;
    # TLA+ sweepothers, Bug 100 (sweep deleted another log's segments): the sweep lists the whole
    # prefix, every log's segments, and takes another log's for its own unnamed blobs
    sweepothers) mutate $SL "    for (String full : store.list(path(c.prefix(), c.logId(), \"seg-\"))) {
      long ordinal = ordinalAt(c.prefix(), c.logId(), full); // -1: none of this log's segments" "    for (String full : store.list(c.prefix() + \"/\")) {
      long ordinal = ordinalOf(full.substring(full.lastIndexOf('/') + 1));" ;;
    # a creation that found another writer's log keeps its segment 0, which no sweep lists
    creationleak) mutate $SL "      abandon(prefix, logId, name);
      created(checkpoint, e);" "      created(checkpoint, e);" ;;
    # TLA+ sdkretry: an append whose reply was lost is sent again below the runtime
    sdkretry) mutate $SL "        a = store.append(path(seg), frame);" "        try {
          a = store.append(path(seg), frame);
        } catch (UncheckedIOException | SegmentStore.Throttled retried) {
          a = store.append(path(seg), frame);
        }" ;;
    # TLA+ overlimit: Installs set a limit one past the store's block limit
    overlimit) mutate $SL "    this.limit = options.limit() > 0 ? options.limit() : store.defaultLimit();
    if (limit > store.maxBlocks()) {" "    this.limit = options.limit() > 0 ? options.limit() + 1 : store.defaultLimit();
    if (limit > store.maxBlocks() + 1) {" ;;
    # Bug 115: a writer sizes its largest record by its own K, not the store's block limit
    kbound) mutate $SL "    long frame = Math.min(store.maxBlockBytes(), blocks > 1 ? room / (blocks - 1) : room);" "    long frame = Math.min(store.maxBlockBytes(), limit > 1 ? room / (limit - 1) : room);" ;;
    # the read through an append skips its read for a copy at the kept view's end, past the limit
    fastvoid) mutate $SL "          && s.records() + 1 == cp.index && cp.index <= seg.limit()) {" "          && s.records() + 1 == cp.index) {" ;;
    # a walk that read short of the copy's segment, before any end, taken for void (the model's
    # shortvoid)
    shortvoid) mutate $SL "      if (w.at == cp.ordinal) {
        return null; // read short of the copy: read again" "      if (w.at == cp.ordinal) {
        return VOID; // read short of the copy: read again" ;;
    # Bug 158: a checkpoint that cannot learn a segment's end retires it without one (SG11)
    retireendless) mutate $SL "          if (end == null) {
            endless = s;
            break;
          }
          retiring.add(LogEnvelope.encodeRetiredSegment(new RetiredSegment(s.ordinal(), s.name(),
              s.location(), end.encode(), now)));" "          retiring.add(LogEnvelope.encodeRetiredSegment(new RetiredSegment(s.ordinal(), s.name(),
              s.location(), end == null ? null : end.encode(), now)));" ;;
    # Bug 164: an append near its segment's end copies a GC record too (SG9)
    gccopy) mutate $SL "        if (options.copies() && after != null && !skip.contains(after.name())
            && a.blocks() + copyWindow(seg) > seg.limit()
            && LogEnvelope.decodeRecord(record).isIntention()) {" "        if (options.copies() && after != null && !skip.contains(after.name())
            && a.blocks() + copyWindow(seg) > seg.limit()) {" ;;
    # TLA+ ckheldlive: a checkpoint built from the catalog object held sends its replace
    # conditioned on the live version: an Install or a checkpoint that landed since is overwritten
    ckheldlive) mutate $SL "        Receipt r = catalog.replace(c.view().tail(), checkpoint, records);" "        Receipt r = catalog.replace(catalog.read().tail(), checkpoint, records);" ;;
    # TLA+ sweepunlanded: a checkpoint whose replace lost is held as written, and the trim's sweep
    # acts on it
    sweepunlanded) mutate $SL "      } catch (LogConflictException e) {
        // an Install or another checkpoint landed: read again
      }" "      } catch (LogConflictException e) {
        List<Seg> kept = new ArrayList<>();
        for (Seg s : c.segs()) {
          if (s.ordinal() >= t.position.ordinal()) {
            kept.add(s);
          }
        }
        List<RetiredSegment> ret = new ArrayList<>();
        for (byte[] b : records) {
          RetiredSegment x = LogEnvelope.decodeRecord(b).retiredSegment();
          if (x != null) {
            ret.add(x);
          }
        }
        cached = new Cat(c.view(), c.logId(), checkpoint, t.position, c.recorded(), c.prefix(),
            List.copyOf(kept), List.copyOf(ret));
        return;
      }" ;;
    # a checkpoint sent from the catalog object held, whatever its log read of another writer's
    # compaction
    ckunguarded) mutate $SL "    if (gc != null && gc.compareTo(c.ck()) > 0) {" "    if (gc != null && gc.compareTo(c.ck()) > 0 && gc == null) {" ;;
    # a trim that sweeps from the catalog object held, though its checkpoint does not cover the trim
    trimuncovered) mutate $SL "    if (c == null || !c.logId().equals(t.logId) || c.ck().compareTo(t.position) < 0) {" "    if (c == null || !c.logId().equals(t.logId)) {" ;;
    # the read through an append decides by the last copy the log holds
    lastcopy) mutate $SL "    for (Copy cp : r.copies) {" "    List<Copy> order = new ArrayList<>(r.copies);
    java.util.Collections.reverse(order);
    for (Copy cp : order) {" ;;
  esac
}
