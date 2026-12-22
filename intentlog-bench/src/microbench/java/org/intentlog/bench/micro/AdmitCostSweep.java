package org.intentlog.bench.micro;

import java.nio.file.Path;
import java.util.Arrays;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.bench.Clock;
import org.intentlog.bench.CsvSink;

public final class AdmitCostSweep {

    private static final int[] SIZES = {10, 100, 1000, 5000, 10000};
    private static final String VERDICT = "admissible";
    private static final int STATE_FACTS = 1000;
    private static final int WARMUP = 1000;
    private static final int MEASURE = 10000;
    private static final int RUNS = 10;
    private static volatile boolean sink;

    private AdmitCostSweep() {}

    public static void main(final String[] args) throws Exception {
        final Path out = Path.of("target", "sweep", "admit-cost.csv");
        try (CsvSink csv = new CsvSink(out, "rulebase_size,ms_per_admit_on,ms_per_admit_off,speedup")) {
            for (final int size : SIZES) {
                final String rules = RulesetWorkload.generateRules(size, VERDICT);
                final String state = RulesetWorkload.generateState(STATE_FACTS);
                final String intent = RulesetWorkload.generateIntention();

                final AdmissibilityEvaluator on  = new AdmissibilityEvaluator(rules, true);
                final AdmissibilityEvaluator off = new AdmissibilityEvaluator(rules, false);

                final double onMs  = medianMsPerOp(on,  state, intent);
                final double offMs = medianMsPerOp(off, state, intent);
                final double speedup = offMs / onMs;

                csv.row("%d,%.4f,%.4f,%.2f", size, onMs, offMs, speedup);
                System.out.printf("[admit-cost] size=%d on=%.4f ms off=%.4f ms speedup=%.2fx%n",
                    size, onMs, offMs, speedup);
            }
        }
        System.out.println("[admit-cost] wrote " + out);
    }

    private static double medianMsPerOp(final AdmissibilityEvaluator e, final String s, final String i) {
        final double[] runs = new double[RUNS];
        for (int run = 0; run < RUNS; run++) {
            for (int w = 0; w < WARMUP; w++) sink = e.admits(s, i) ^ sink;
            final long start = Clock.nowNanos();
            for (int k = 0; k < MEASURE; k++) sink = e.admits(s, i) ^ sink;
            runs[run] = Clock.elapsedMsPerOp(start, MEASURE);
        }
        Arrays.sort(runs);
        return runs[RUNS / 2];
    }
}
