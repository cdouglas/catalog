----------------------------- MODULE MCSegments -----------------------------
(* Scenarios for SegmentedLog: what each writer appends, in order. *)
EXTENDS SegmentedLog

OneEach == [w \in {1, 2} |-> IF w = 1 THEN << "a" >> ELSE << "b" >>]
TwoEach == [w \in {1, 2} |-> IF w = 1 THEN << "a", "c" >> ELSE << "b", "d" >>]
\* Writer 1 appends again after writer 2 may have moved the log on.
TwoOne == [w \in {1, 2} |-> IF w = 1 THEN << "a", "c" >> ELSE << "b" >>]
Three == [w \in {1, 2, 3} |-> CASE w = 1 -> << "a" >> [] w = 2 -> << "b" >> [] OTHER -> << "c" >>]

-----------------------------------------------------------------------------
(* Witnesses: each Not_ invariant must be violated by some configuration
   (check.py --witnesses), so the passing configurations reach the branch. *)

Not_Rotated == Len(chain) < 2
Not_TwoRotations == Len(chain) < 3
\* Two installed segments open at once: an Install ran ahead.
Not_TwoOpen == ~\E i, j \in 1..Len(chain) : i < j /\ Open(i) /\ Open(j)
\* A record in a segment after one that is open.
Not_RecordWaits ==
  ~\E i, j \in 1..Len(chain) : i < j /\ Open(i) /\ \E f \in 1..Len(SegFr(j)) : SegFr(j)[f].r # Seal
Not_SealFrame == ~seen.seal
\* A segment that ended at its limit, with no seal frame.
Not_LimitEnded ==
  ~\E i \in 1..Len(chain) : ~HasSeal(SegFr(i)) /\ lims[i - 1] >= 0 /\ Lead(SegFr(i)) >= lims[i - 1]
Not_VoidByReply == ~seen.voidreply
Not_VoidRead == ~seen.void
Not_AckedSecondCopy == ~seen.second
Not_Full == ~seen.full
Not_InstallLost == ~seen.caslost
Not_CheckpointMoved == cat.ck.ord = 0 /\ cat.ck.rec = 0
Not_Retired == ~seen.retired
Not_Swept == ~seen.swept
\* The compactor's replace from the catalog object it holds loses to an
\* Install (and is sent again after a read); its sweep, from a version older
\* than the live one, deletes a blob. (States in which each step is enabled:
\* a ghost flag would double the state space.)
Not_CheckpointLost ==
  ~(/\ pendCk # None /\ Named(cc, pendCk.ord) /\ cc.ver # cat.ver
    /\ After(pendCk.ord, pendCk.rec, cc.ck.ord, cc.ck.rec))
Not_SweptHeld == ~(comp.sw < MaxSweep /\ cc.ver # cat.ver /\ Sweepable(cc) # {})
Not_Writer404 == ~seen.w404
Not_Reader404 == ~seen.r404
Not_ReadNext == ~seen.rnext
Not_LateLanding == ~seen.late
\* A read-through read short of its copy, before any end, and read again; a
\* copy judged void that a later Install's segment carries in the log.
Not_ShortReadThrough == ~seen.shortrt
\* A record twice in the log (a copy the runtime knew of).
Not_Copy == \A i, j \in 1..Len(Abstract) : i # j => Abstract[i] # Abstract[j]
=============================================================================
