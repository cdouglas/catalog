--------------------------------- MODULE MC ---------------------------------
(* Scenarios for CatalogCommit: what each writer commits, in order. *)
EXTENDS CatalogOracles

Ents == {"a", "b"}

\* A transaction (CatalogMutation, a catalog transaction), and an operation
\* FileIOCatalog restages on a fresh read when it conflicts.
T(rd, wr) == [rd |-> rd, wr |-> wr, cr |-> None, retry |-> FALSE]
Op(rd, wr) == [rd |-> rd, wr |-> wr, cr |-> None, retry |-> TRUE]
Create(p) == [rd |-> {p}, wr |-> {p}, cr |-> p, retry |-> FALSE]

\* Writer 2 reads what writer 1 writes.
Contend == [w \in {1, 2} |->
              IF w = 1 THEN << T({"a"}, {"a"}) >> ELSE << T({"a", "b"}, {"b"}) >>]

\* Two transactions each, so compaction races appends.
TwoEach == [w \in {1, 2} |->
              IF w = 1 THEN << T({"a"}, {"a"}), T({"b"}, {"b"}) >>
              ELSE << T({"a", "b"}, {"b"}), T({"a"}, {"a"}) >>]

\* Writer 1 fills the log and compacts it while writer 2's append retries
\* (the shrink path).
Long == [w \in {1, 2} |->
           IF w = 1 THEN << T({"a"}, {"a"}), T({"a"}, {"a"}), T({"a"}, {"a"}) >>
           ELSE << T({"b"}, {"b"}) >>]

\* Creates in different parents (Bug 10).
Creates == [w \in {1, 2} |-> << Create(IF w = 1 THEN "a" ELSE "b") >>]

\* A transaction that only reads.
ReadOnly == [w \in {1, 2} |->
               IF w = 1 THEN << T({"a"}, {"a"}) >> ELSE << T({"a"}, {}) >>]

\* Three writers, one transaction each.
Three == [w \in {1, 2, 3} |->
            CASE w = 1 -> << T({"a"}, {"a"}) >>
              [] w = 2 -> << T({"a", "b"}, {"b"}) >>
              [] OTHER -> << T({"b"}, {"b"}) >>]

\* Operations FileIOCatalog restages, and a catalog transaction
\* (TestCatalogFaultProperties).
OpsAndTxn == [w \in {1, 2} |->
                IF w = 1 THEN << Op({"a"}, {"a"}), T({"a", "b"}, {"b"}) >>
                ELSE << Op({"a"}, {"a"}) >>]

\* TestCatalogRaceProperties: A (writer 1) and two racers. RaceOp: A is an
\* operation that conflicts with the first racer; RaceTxn: A is a catalog
\* transaction that reads what the first racer writes.
RaceOp == [w \in {1, 2, 3} |->
             CASE w = 1 -> << Op({"a"}, {"a"}) >>
               [] w = 2 -> << Op({"a"}, {"a"}) >>
               [] OTHER -> << Op({"b"}, {"b"}) >>]
RaceTxn == [w \in {1, 2, 3} |->
              CASE w = 1 -> << T({"a", "b"}, {"b"}) >>
                [] w = 2 -> << Op({"a"}, {"a"}) >>
                [] OTHER -> << Op({"b"}, {"b"}) >>]
\* One racer: A, a catalog transaction, reads what it writes.
RaceTxn1 == [w \in {1, 2} |->
               IF w = 1 THEN << T({"a", "b"}, {"b"}) >> ELSE << Op({"a"}, {"a"}) >>]
RaceCreates1 == [w \in {1, 2} |->
                   << [Create(IF w = 1 THEN "a" ELSE "b") EXCEPT !.retry = TRUE] >>]
RaceCreates == [w \in {1, 2, 3} |->
                  CASE w = 1 -> << [Create("a") EXCEPT !.retry = TRUE] >>
                    [] w = 2 -> << [Create("b") EXCEPT !.retry = TRUE] >>
                    [] OTHER -> << Op({"b"}, {"b"}) >>]

\* Conflict encodings: a table's concerns are entities, and its version, v,
\* one more that every change of the table writes. A record reads the
\* concerns it depends on: a property change (writer 1) and an append to
\* main (writer 2) read only their own concern, so either applies after the
\* other (concern-vector); a change the encoding cannot see into, full
\* metadata or a schema change (writer 3), reads v, the Lamport witness.
CEnts == {"v", "props", "main"}
Concerns == [w \in {1, 2, 3} |->
               CASE w = 1 -> << T({"props"}, {"props", "v"}) >>
                 [] w = 2 -> << T({"main"}, {"main", "v"}) >>
                 [] OTHER -> << T({"v"}, {"v", "props", "main"}) >>]
\* Two of each: compaction and copies race the concern records.
Concerns2 == [w \in {1, 2} |->
                IF w = 1 THEN << T({"props"}, {"props", "v"}), T({"v"}, {"v", "props", "main"}) >>
                ELSE << T({"main"}, {"main", "v"}), T({"props"}, {"props", "v"}) >>]
\* Blind appends (blind-append): each reads nothing, so both apply in either
\* order; a copy of one would apply again but for its id.
BlindAppends == [w \in {1, 2} |-> << T({}, {"main", "v"}) >>]
\* Validated commits (partition-vector, manifest-window): a commit to main that
\* checks a partition reads it and writes it. Commits checking and writing
\* partitions p1 and p2 (writers 1 and 2) apply in either order; a third on p1
\* conflicts with the first, whichever lands second.
PEnts == {"v", "main", "p1", "p2"}
Validated == [w \in {1, 2, 3} |->
                CASE w = 1 -> << T({"p1"}, {"p1", "main", "v"}) >>
                  [] w = 2 -> << T({"p2"}, {"p2", "main", "v"}) >>
                  [] OTHER -> << T({"p1"}, {"p1", "main", "v"}) >>]

\* Tables and views (docs/VIEWS.md; RSM's named actions): a create of kind k
\* named n in namespace p, bound by name (the default create condition) or by
\* the namespace's version; a view's update; a drop; a rename to tn in tp; a
\* namespace's drop. Each is one operation, not restaged, in the free
\* schedule: a writer whose read refuses one ends it with no commit.
Nm(op, k, p, n, by, tp, tn) ==
  [rd |-> {}, wr |-> {}, cr |-> None, retry |-> FALSE,
   nm |-> [op |-> op, k |-> k, p |-> p, n |-> n, by |-> by, tp |-> tp, tn |-> tn]]
Make(k, p, n) == Nm("create", k, p, n, "name", None, None)
MakeByVersion(k, p, n) == Nm("create", k, p, n, "version", None, None)
UpdateView(p, n) == Nm("update", "view", p, n, None, None, None)
PropsOf(p, n) == Nm("props", "view", p, n, None, None, None)
Drop(k, p, n) == Nm("drop", k, p, n, None, None, None)
Move(k, p, n, tp, tn) == Nm("rename", k, p, n, "name", tp, tn)
DropNs(p) == Nm("dropns", None, p, None, None, None, None)

\* A table and a view take one name, a.x, then the view moves to b.y as a
\* table takes that name (V7: either kind's binding counts the other's).
Names == [w \in {1, 2} |->
            IF w = 1 THEN << Make("table", "a", "x"), Make("table", "b", "y") >>
            ELSE << Make("view", "a", "x"), Move("view", "a", "x", "b", "y") >>]
\* The table's create binds by the namespace's version, the view's by name:
\* writers may mix the create conditions.
NamesMixed == [w \in {1, 2} |->
                 IF w = 1 THEN << MakeByVersion("table", "a", "x") >>
                 ELSE << Make("view", "a", "x"), Drop("view", "a", "x") >>]
\* A view's create and its namespace's drop, staged on one read (V8).
ViewNsDrop == [w \in {1, 2} |->
                 IF w = 1 THEN << Make("view", "a", "x") >> ELSE << DropNs("a") >>]
\* Two updates of a view staged on one version (V6).
ViewUpdates == [w \in {1, 2} |->
                  IF w = 1 THEN << Make("view", "a", "x"), UpdateView("a", "x") >>
                  ELSE << UpdateView("a", "x") >>]
\* Changes of a view's properties alone (docs/SPEC.md "Property Changes"),
\* racing one another and an update, which they land past (V13).
ViewProps == [w \in {1, 2} |->
                IF w = 1 THEN << Make("view", "a", "x"), PropsOf("a", "x") >>
                ELSE << UpdateView("a", "x"), PropsOf("a", "x") >>]
\* A change of a view's properties alone racing the view's rename away and
\* back: one staged before the rename must not land (identity_version).
ViewPropsRename == [w \in {1, 2} |->
                      IF w = 1 THEN << Make("view", "a", "x"), PropsOf("a", "x") >>
                      ELSE << Move("view", "a", "x", "b", "y"), Move("view", "b", "y", "a", "x") >>]

NoSkew2 == [w \in {1, 2} |-> 0]
NoSkew3 == [w \in {1, 2, 3} |-> 0]
Behind2 == [w \in {1, 2} |-> IF w = 1 THEN 0 ELSE 2]
Behind3 == [w \in {1, 2, 3} |-> IF w = 1 THEN 0 ELSE 2]

\* Retention: no GC.
GcOff == -1
-----------------------------------------------------------------------------
(* Witnesses: each Not_ invariant must be violated by some configuration
   (check.py), so the passing configurations are known to reach the branch. *)

Not_Shrink == \A w \in Writers : ws[w].pc # "shrink"           \* append race, file compacted
Not_CasAfterFreshRead == \A w \in Writers : ws[w].pc # "cas"   \* FreshForCAS
Not_Rebase == \A w \in Writers : ws[w].pc # "rebase"           \* CAS conflict
Not_StaleAppend == \A w \in Writers : ~(ws[w].pc = "loop" /\ ws[w].stale)
Not_Throttled == \A w \in Writers : ws[w].pc # "throttled"
Not_Full == \A w \in Writers : ~ws[w].full                     \* SegmentLimitException
Not_FinalRead == \A w \in Writers :
  ~(ws[w].pc = "loop" /\ ws[w].att >= MaxAttempts /\ ~ws[w].amb /\ ws[w].unres)
Not_LateLanding == \A i \in inflight : file.gen # i.x.cond
\* A record twice in the log: exactly-once is not vacuous.
Not_DuplicateRecord ==
  \A i, j \in 1..Len(Txns(file.log)) : i # j => Txns(file.log)[i].id # Txns(file.log)[j].id
\* A record in the log that replay rejected, of a commit that failed.
Not_FailedButLanded ==
  \A e \in ended : e.out = "failed" => \A i \in 1..Len(Txns(file.log)) : Txns(file.log)[i].id # e.id
\* The horizon replay reaches: a GC record follows the checkpoint that precedes it.
Not_Horizon == LiveR.H = 0
\* A GC record in the log.
Not_GcRecord == \A i \in 1..Len(file.log) : ~IsGc(file.log[i])
Not_UnknownWithoutFault == \A e \in ended : e.out = "unknown" => e.cf
Not_Unknown == \A e \in ended : e.out # "unknown"
Not_CommittedAfterFault == \A e \in ended : e.cf => e.out # "committed"
\* The log runs past max.append.count (a soft limit).
Not_Overshoot == Len(Txns(file.log)) <= MaxCount \/ MaxCount = 0
\* The fuzzers' schedules: one operation ran inside another; two did (race);
\* an operation was restaged; A, a transaction, failed by a race.
Not_Preempted == sched.racers = {}
Not_TwoRacers == Cardinality(sched.racers) < 2
Not_Restaged == \A w \in Writers : ws[w].pc # "restage"
Not_RaceFailedA == res[1] # "failed"
\* Interleavings the fuzzers do not produce: a timed-out write that can still
\* land after its commit reported; a writer whose clock is at or behind the
\* horizon; a writer resolving a lost reply after GC dropped its id.
Not_LateLandingAfterEnd ==
  \A i \in inflight : file.gen = i.x.cond => ws[i.w].txn # None /\ ws[i.w].txn.id = i.id
Not_ClockBehindHorizon == \A w \in Writers : Clock(w) > LiveR.H
Not_ResolveAfterGc ==
  \A w \in Writers :
    ~(ws[w].pc = "resolve" /\ ws[w].txn.id \in IdsOf(Hist) /\ ws[w].txn.id \notin LiveR.C)
Not_Exhausted == \A w \in Writers : ~(ws[w].pc = "loop" /\ ws[w].att >= MaxAttempts)
\* F4's outcome properties are not vacuous: a commit judged applied that went on
\* to compact (CommitStands), one that failed with another transaction applied
\* since its snapshot (FailedExplained), and a fault past a commit's own
\* requests (pf), which no outcome property excuses.
\* F1: a record's copy in the log below the floor, its id applied (the probe
\* path's resend after a replace paged its id; only the floor rejects it).
Not_CopyBelowFloor ==
  \A i \in 1..Len(file.log) :
    IsTxn(file.log[i]) => ~(file.log[i].id \in IdsOf(file.chk.st.hist)
                             /\ file.log[i].id.ts <= file.chk.F)
Not_Judged == \A e \in ended : ~e.judged
Not_FailedRaced == \A e \in ended : ~(e.out = "failed" /\ e.rc)
Not_PastFaultOnly == \A e \in ended : ~(e.pf /\ ~e.cf)

\* Compaction after the commit (CompactAfter): one landed (its incarnation's
\* third part is 0); one lost its race (the object changed since the
\* commit's record landed); an append lost its race to one.
CompactionInc == file.inc[1] # 0 /\ file.inc[3] = 0
Not_CompactionLanded == ~CompactionInc
Not_CompactionLost == \A w \in Writers : ~(ws[w].pc = "compact" /\ file.gen # ws[w].lr.gen)
Not_LostToCompaction ==
  \A w \in Writers : ~(ws[w].pc \in {"tailread", "refresh"} /\ CompactionInc)
\* A compaction sent again, with the records that beat it, landed (its
\* incarnation has a fourth part); and one whose PageOut replay refused, as
\* a record it copied changed the block (a page put that no PageOut names).
Not_CompactionResent == Len(file.inc) # 4
Not_ResentPageOutRefused ==
  ~(Len(file.inc) = 4 /\ \E i \in DOMAIN file.log : IsPo(file.log[i])
                        /\ \A p \in LiveR.P : PageName(p) # PageName(file.log[i]))

\* Tables and views: replay rejected a named action's record (a name the other
\* kind took, a view's update on a stale version, a namespace's drop that lost
\* to a create in it).
Not_NamedRejected ==
  \A i \in 1..Len(Txns(file.log)) :
    Txns(file.log)[i].nm # None => Txns(file.log)[i].id \in IdsOf(Hist)
\* A writer's named operation, the last it ended, failed: replay rejected its
\* record, or the commit loop's read did before it wrote (a view's update on a
\* stale version).
Not_NamedFailed ==
  \A w \in Writers : ~(res[w] = "failed" /\ ws[w].pc = "idle" /\ ws[w].k > 1
                       /\ NmOf(Shapes[w][ws[w].k - 1]) # None)

\* Paging (COMMITTED_PAGING.md). A CAS's PageOut applied: the floor above
\* the horizon. A writer about to judge its record by a read whose id is
\* paged. An orphan page; a sweep that deleted one; a CAS whose put failed.
Not_Floor == LiveR.F = LiveR.H
Not_PageOutInLog == \A i \in 1..Len(file.log) : ~IsPo(file.log[i])
Not_PagedOwnId ==
  \A w \in Writers :
    ~(ws[w].pc \in {"rebase", "shrink", "resolve", "loop"} /\ ws[w].txn # None
      /\ ws[w].txn.id # None /\ ws[w].txn.id \notin LiveR.C
      /\ LiveR.H < ws[w].txn.id.ts /\ ws[w].txn.id.ts <= LiveR.F)
Not_Orphan == \A pg \in store : \E p \in LiveR.P : PageName(p) = pg
Not_Swept == nsw = 0
\* Two pages referenced at once; a page GC dropped (H raised past a top).
Not_TwoPages == Cardinality(LiveR.P) < 2
Not_PageBelowHorizon == \A pg \in store : Top(pg) > LiveR.H
=============================================================================
