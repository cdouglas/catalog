package org.intentlog.admissibility.bench;

import java.io.BufferedWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.admissibility.Workload;
import org.intentlog.admissibility.WorkloadBuilder;

public final class SingleEngineOverheadExperiment {

    private static final int APPENDS = 1000;
    private static volatile boolean sink;

    private SingleEngineOverheadExperiment() {}

    public static void main(final String[] args) throws Exception {
        final Path out = Path.of("target", "sweep", "single-engine-overhead.csv");
        Files.createDirectories(out.getParent());

        final Workload w = new WorkloadBuilder(100, 10000, 1).build();
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator(w.rulesetText());
        final String state = w.stateFactsText();
        final String intent = w.intentionFactText();

        for (int i = 0; i < 10; ++i) sink = eval.admits(state, intent) ^ sink;

        final long flatStart = System.nanoTime();
        for (int i = 0; i < APPENDS; ++i) {
            sink = flatCommit(intent) ^ sink;
        }
        final long flatNs = System.nanoTime() - flatStart;

        final long layeredStart = System.nanoTime();
        for (int i = 0; i < APPENDS; ++i) {
            sink = eval.admits(state, intent) ^ sink;
        }
        final long layeredNs = System.nanoTime() - layeredStart;

        final double flatMsPerOp = flatNs / 1e6 / APPENDS;
        final double layeredMsPerOp = layeredNs / 1e6 / APPENDS;
        final double overheadX = layeredMsPerOp / flatMsPerOp;

        try (BufferedWriter csv = Files.newBufferedWriter(out)) {
            csv.write("appends,flat_ms_per_op,layered_ms_per_op,overhead_x\n");
            csv.write(String.format(Locale.ROOT, "%d,%.4f,%.4f,%.2f%n",
                APPENDS, flatMsPerOp, layeredMsPerOp, overheadX));
        }
        System.out.printf(Locale.ROOT, "[single-engine] flat=%.4f ms/op  layered=%.4f ms/op  overhead=%.2fx%n",
            flatMsPerOp, layeredMsPerOp, overheadX);
    }

    private static boolean flatCommit(final String intent) {
        return intent.length() > 0;
    }
}
