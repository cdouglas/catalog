--------------------------- MODULE MC_Admissibility ---------------------------
(* Concrete bounds for AdmissibilityCommit. The oracle is monotone: accept
   iff state >= 1, uniform across records and rulesets. *)
EXTENDS AdmissibilityCommit

MCRecords == {1, 2}
MCStates == {0, 1, 2}
MCRulesets == {1}
MCMaxLen == 4

\* Monotone oracle: s = 0 rejects, s >= 1 accepts.
MCVerdict ==
  [r \in MCRecords, s \in MCStates, k \in MCRulesets |->
     IF s >= 1 THEN "accept" ELSE "reject"]

=============================================================================
