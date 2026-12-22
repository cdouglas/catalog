package org.intentlog.bench.micro;

import java.nio.file.Path;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.bench.CsvSink;

public final class ClosureSizeSweep {

    private static final int[] SIZES = {10, 100, 1000, 5000, 10000};
    private static final String VERDICT = "admissible";

    private ClosureSizeSweep() {}

    public static void main(final String[] args) throws Exception {
        final Path out = Path.of("target", "sweep", "closure.csv");
        try (CsvSink csv = new CsvSink(out, "rulebase_size,closure_size,closure_ratio")) {
            for (final int size : SIZES) {
                final String rules = RulesetWorkload.generateRules(size, VERDICT);
                final AdmissibilityEvaluator eval = new AdmissibilityEvaluator(rules);
                final int closure = eval.closureSize(VERDICT);
                final double ratio = (double) closure / size;
                csv.row("%d,%d,%.4f", size, closure, ratio);
                System.out.printf("[closure] size=%d closure=%d ratio=%.4f%n", size, closure, ratio);
            }
        }
        System.out.println("[closure] wrote " + out);
    }
}
