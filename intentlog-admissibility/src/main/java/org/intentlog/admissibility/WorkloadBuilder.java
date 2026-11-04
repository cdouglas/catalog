package org.intentlog.admissibility;

import java.util.Objects;
import java.util.Random;

public final class WorkloadBuilder {

    /** Number of EDB predicates the catalog state is spread over. */
    public static final int BASE_PREDICATES = 10;

    private final int rulesetSize;
    private final int catalogStateSize;
    private final int rulesPerIntention;
    private final long seed;

    public WorkloadBuilder(final int rulesetSize, final int catalogStateSize, final int rulesPerIntention) {
        if (rulesetSize <= 0) {
            throw new IllegalArgumentException("rulesetSize must be >= 1");
        }
        if (catalogStateSize <= 0) {
            throw new IllegalArgumentException("catalogStateSize must be >= 1");
        }
        if (rulesPerIntention <= 0 || rulesPerIntention > BASE_PREDICATES) {
            throw new IllegalArgumentException("rulesPerIntention must be in [1," + BASE_PREDICATES + "]");
        }
        if (rulesetSize < rulesPerIntention + 1) {
            throw new IllegalArgumentException("rulesetSize must leave room for the main rule plus padding");
        }
        this.rulesetSize = rulesetSize;
        this.catalogStateSize = catalogStateSize;
        this.rulesPerIntention = rulesPerIntention;
        // One deterministic seed per sweep point so numbers reproduce across runs.
        this.seed = mixSeed(rulesetSize, catalogStateSize, rulesPerIntention);
    }

    public Workload build() {
        final Random rng = new Random(this.seed);
        final String ruleset = buildRuleset(rng);
        final String state = buildState(rng);
        final String intention = buildIntention(rng);
        return new Workload(ruleset, state, intention);
    }

    private String buildRuleset(final Random rng) {
        final StringBuilder sb = new StringBuilder();
        // Main rule: admissible(X) :- p0(X,Y0), p1(X,Y1), ..., p_{k-1}(X,Y_{k-1}).
        sb.append("admissible(X) :- ");
        for (int i = 0; i < this.rulesPerIntention; ++i) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append('p').append(i).append("(X,Y").append(i).append(')');
        }
        sb.append(".\n");
        final int padding = this.rulesetSize - 1;
        for (int i = 0; i < padding; ++i) {
            final int j = rng.nextInt(BASE_PREDICATES);
            // Distinct head per padding rule keeps the dependency graph a DAG.
            sb.append("pad").append(i).append("(X) :- p").append(j).append("(X,Y").append(i).append(").\n");
        }
        return sb.toString();
    }

    private String buildState(final Random rng) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < this.catalogStateSize; ++i) {
            final int pred = rng.nextInt(BASE_PREDICATES);
            final int x = rng.nextInt(100);
            final int y = rng.nextInt(100);
            sb.append('p').append(pred).append('(').append(x).append(',').append(y).append(").\n");
        }
        return sb.toString();
    }

    private String buildIntention(final Random rng) {
        // Pick an X in the active domain so the admissibility check is interesting
        // (admissible/1 may or may not fire depending on p0..p_{k-1} coverage).
        final int x = rng.nextInt(100);
        return "request(" + x + ").\n";
    }

    private static long mixSeed(final int a, final int b, final int c) {
        long h = 0x9e3779b97f4a7c15L;
        h = Long.rotateLeft(h ^ a, 13) * 0xbf58476d1ce4e5b9L;
        h = Long.rotateLeft(h ^ b, 17) * 0x94d049bb133111ebL;
        h = Long.rotateLeft(h ^ c, 19) * 0xc2b2ae3d27d4eb4fL;
        return h;
    }

    public int rulesetSize() { return this.rulesetSize; }
    public int catalogStateSize() { return this.catalogStateSize; }
    public int rulesPerIntention() { return this.rulesPerIntention; }

    @Override
    public boolean equals(final Object o) {
        if (!(o instanceof WorkloadBuilder other)) return false;
        return this.rulesetSize == other.rulesetSize
            && this.catalogStateSize == other.catalogStateSize
            && this.rulesPerIntention == other.rulesPerIntention;
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.rulesetSize, this.catalogStateSize, this.rulesPerIntention);
    }
}
