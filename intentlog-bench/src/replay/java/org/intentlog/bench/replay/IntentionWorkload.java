package org.intentlog.bench.replay;

import java.util.Random;

public final class IntentionWorkload {

    private static final long SEED = 2026_12_21L ^ 0x7265706C6179L;
    private final Random rng;
    private int step;

    public IntentionWorkload() {
        this.rng = new Random(SEED);
        this.step = 0;
    }

    /**
     * 10:1 mix of two intention types.
     * Type A ("write"): request(N).
     * Type B ("update-with-authorization"): request(N). auth(N).
     * Both are admissible under the shared ruleset when the ruleset's
     * verdict depends only on the p_i prefix populated by the state.
     */
    public String nextIntentionFactText() {
        final int domain = rng.nextInt(1000);
        final int t = step++ % 11;
        if (t == 10) {
            return String.format("request(%d). auth(%d).%n", domain, domain);
        }
        return String.format("request(%d).%n", domain);
    }
}
