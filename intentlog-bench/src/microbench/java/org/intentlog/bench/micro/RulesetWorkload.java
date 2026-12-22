package org.intentlog.bench.micro;

import java.util.Random;

public final class RulesetWorkload {

    private static final long SEED = 2026_12_21L;

    private RulesetWorkload() {}

    /**
     * Generate N rules forming a layered DAG. The verdict predicate is
     * reachable from a controlled subset of the rule heads, so closureSize
     * is predictable. Specifically: rule i has head p_i and one body atom
     * p_j where j = i % branchFactor. The verdict is admissible/1 with a
     * body that touches a 10% prefix of the predicates. Thus the closure
     * is deterministic and grows linearly with that prefix.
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
            final int bodyIdx = (i == 0) ? ruleCount : rng.nextInt(ruleCount) + ruleCount;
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
