package org.intentlog.bench.micro;

import java.util.Random;

public final class RulesetWorkload {

    private static final long SEED = 2026_12_21L;

    private RulesetWorkload() {}

    /**
     * Generate a ruleset of {@code ruleCount} rules plus one verdict rule.
     *
     * <p><b>Verdict rule.</b> The verdict predicate has head {@code verdict(X)}
     * and a conjunctive body of {@code p_i(X)} atoms for {@code i} in
     * {@code [0, closurePrefix)}, where
     * {@code closurePrefix = max(1, ruleCount / 10)}.
     *
     * <p><b>Body rules.</b> Each rule {@code p_i(X) :- q_j(X).} carries one
     * body atom. The index {@code j} is drawn as
     * {@code rng.nextInt(ruleCount) + ruleCount} (seeded with
     * {@code SEED ^ ruleCount}), so {@code j} falls in
     * {@code [ruleCount, 2*ruleCount)}.
     *
     * <p><b>EDB gap.</b> {@link #generateState} emits {@code q} facts with
     * indices in {@code [100000, 100000+factCount)}.  The rule-body indices
     * {@code [ruleCount, 2*ruleCount)} and the state indices
     * {@code [100000, ...)} are intentionally disjoint for any
     * {@code ruleCount} used in the bench.  The ruleset therefore never
     * derives new facts, and the microbench measures closure traversal and
     * engine-setup overhead against a non-deriving EDB.  This is the floor
     * cost admissibility pays per commit.
     *
     * <p><b>Closure shape.</b> The dependency closure of the verdict predicate
     * under head-to-body BFS is deterministic and linear in
     * {@code closurePrefix}: the verdict body names exactly
     * {@code closurePrefix} distinct {@code p_i} heads, and each
     * {@code p_i} rule has exactly one body atom.
     */
    public static String generateRules(final int ruleCount, final String verdict) {
        if (ruleCount < 10) {
            throw new IllegalArgumentException("ruleCount must be >= 10");
        }
        final StringBuilder sb = new StringBuilder(ruleCount * 40);
        final Random rng = new Random(SEED ^ ruleCount);

        final int closurePrefix = Math.max(1, ruleCount / 10);

        sb.append(verdict).append("(X) :- ");
        for (int i = 0; i < closurePrefix; i++) {
            if (i > 0) sb.append(", ");
            sb.append("p").append(i).append("(X)");
        }
        sb.append(".\n");

        for (int i = 0; i < ruleCount; i++) {
            final int bodyIdx = (i == 0) ? ruleCount : rng.nextInt(ruleCount) + ruleCount; // i=0 pinned for deterministic first-rule body
            sb.append("p").append(i).append("(X) :- q").append(bodyIdx).append("(X).\n");
        }
        return sb.toString();
    }

    public static String generateState(final int factCount) {
        final StringBuilder sb = new StringBuilder(factCount * 20);
        for (int i = 0; i < factCount; i++) {
            sb.append("q").append(i + 100_000).append("(").append(i).append(").\n");
        }
        for (int i = 0; i < factCount; i++) {
            sb.append("p").append(i).append("(").append(i).append(").\n");
        }
        return sb.toString();
    }

    public static String generateIntention() {
        return "request(1).\n";
    }
}
