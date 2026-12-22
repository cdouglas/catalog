package org.intentlog.admissibility.bench;

import java.io.BufferedWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;

public final class ClosureSizeExperiment {

    private static final int[] RULESET_SIZES = {100, 1000};
    private static final double[] SHARING_FACTORS = {0.0, 0.25, 0.5, 1.0};
    private static final int VERDICTS_PER_CELL = 1000;
    private static final int PREDICATES_POOL = 50;
    private static final int BODY_LEN = 2;
    private static final long SEED = 2026_11_10L;

    private ClosureSizeExperiment() {}

    public static void main(final String[] args) throws Exception {
        final Path out = Path.of("target", "sweep", "closure-size.csv");
        Files.createDirectories(out.getParent());
        try (BufferedWriter csv = Files.newBufferedWriter(out)) {
            csv.write("ruleset_size,sharing_factor,verdict_rank,closure_size\n");
            for (final int rs : RULESET_SIZES) {
                for (final double s : SHARING_FACTORS) {
                    final Random rng = new Random(SEED ^ ((long) rs * 1_000_003L) ^ (long) (s * 1e6));
                    final List<Rule> rules = generate(rs, s, rng);
                    final Map<String, List<Rule>> byHead = index(rules);
                    final List<Integer> sizes = new ArrayList<>();
                    for (int v = 0; v < VERDICTS_PER_CELL; ++v) {
                        final String verdictPred = "p" + rng.nextInt(PREDICATES_POOL);
                        sizes.add(closureSize(verdictPred, byHead));
                    }
                    Collections.sort(sizes);
                    for (int i = 0; i < sizes.size(); ++i) {
                        csv.write(String.format(Locale.ROOT, "%d,%.2f,%d,%d%n",
                            rs, s, i, sizes.get(i)));
                    }
                }
            }
        }
        System.out.println("[closure-size] wrote " + out);
    }

    private static List<Rule> generate(final int n, final double s, final Random rng) {
        final List<Rule> rules = new ArrayList<>(n);
        final int poolShared = Math.max(1, (int) Math.round(PREDICATES_POOL * (1.0 - s)));
        for (int i = 0; i < n; ++i) {
            final String head = "p" + rng.nextInt(poolShared == PREDICATES_POOL ? PREDICATES_POOL : PREDICATES_POOL);
            final List<String> body = new ArrayList<>(BODY_LEN);
            for (int b = 0; b < BODY_LEN; ++b) {
                body.add("p" + rng.nextInt(poolShared));
            }
            rules.add(new Rule(head, body));
        }
        return rules;
    }

    private static Map<String, List<Rule>> index(final List<Rule> rules) {
        final Map<String, List<Rule>> m = new HashMap<>();
        for (final Rule r : rules) {
            m.computeIfAbsent(r.head, k -> new ArrayList<>()).add(r);
        }
        return m;
    }

    private static int closureSize(final String start, final Map<String, List<Rule>> byHead) {
        final Set<String> visited = new HashSet<>();
        final Deque<String> q = new ArrayDeque<>();
        q.add(start);
        int kept = 0;
        while (!q.isEmpty()) {
            final String p = q.poll();
            if (!visited.add(p)) continue;
            final List<Rule> rs = byHead.get(p);
            if (rs == null) continue;
            for (final Rule r : rs) {
                ++kept;
                for (final String b : r.body) if (!visited.contains(b)) q.add(b);
            }
        }
        return kept;
    }

    private record Rule(String head, List<String> body) {}
}
