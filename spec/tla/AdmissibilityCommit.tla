--------------------------- MODULE AdmissibilityCommit ---------------------------
(***************************************************************************)
(* Admissibility over the commit protocol: a record carries an             *)
(* admissibility verdict from an uninterpreted oracle Verdict[record,      *)
(* state, ruleset]. TLC cannot evaluate Datalog, so the oracle is a        *)
(* constant function; the Java evaluator (intentlog-admissibility) stands  *)
(* in for one at runtime. We check two invariants any concrete oracle      *)
(* must satisfy for the substrate's soundness story:                      *)
(*                                                                        *)
(*   AdmissibilityDeterminism: fixed (record, state, ruleset) => same     *)
(*     verdict for every replayer.                                        *)
(*   AdmissibilityStability: a rejection at log position p stays rejected *)
(*     at every later position with a weaker-or-equal state view (same   *)
(*     ruleset, same record).                                             *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
  Records,       \* set of record ids
  States,        \* set of abstract catalog states (totally ordered, as Int)
  Rulesets,      \* set of ruleset ids
  Verdict,       \* [Records \X States \X Rulesets -> {"accept", "reject"}]
  MaxLen         \* a bound on log length (keeps the state space finite)

ASSUME \A r \in Records, s \in States, k \in Rulesets :
       Verdict[r, s, k] \in {"accept", "reject"}

\* Weaker view: smaller state. States are integers; this is the natural order.
Weaker(s1, s2) == s1 <= s2

VARIABLES
  log,     \* Seq of [rec: Records, st: States, k: Rulesets, verdict]
  ruleset  \* the ruleset in force (fixed at Init)

vars == <<log, ruleset>>

Init == log = << >> /\ ruleset \in Rulesets

\* Record one evaluation: the oracle's verdict on (r, s, ruleset).
Record(r, s) ==
  /\ Len(log) < MaxLen
  /\ log' = Append(log, [rec |-> r, st |-> s, k |-> ruleset,
                         verdict |-> Verdict[r, s, ruleset]])
  /\ ruleset' = ruleset

Next == \/ \E r \in Records, s \in States : Record(r, s)
        \/ (Len(log) >= MaxLen /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties *)

\* Every logged verdict matches the oracle on its (rec, st, k).
AdmissibilityDeterminism ==
  \A i \in DOMAIN log :
    log[i].verdict = Verdict[log[i].rec, log[i].st, log[i].k]

\* A rejection at i stays rejected at every later j with a weaker-or-equal
\* view, same ruleset, same record.
AdmissibilityStability ==
  \A i, j \in DOMAIN log :
    (i < j /\ log[i].verdict = "reject" /\ log[i].k = log[j].k
     /\ log[i].rec = log[j].rec /\ Weaker(log[j].st, log[i].st))
    => log[j].verdict = "reject"

=============================================================================
