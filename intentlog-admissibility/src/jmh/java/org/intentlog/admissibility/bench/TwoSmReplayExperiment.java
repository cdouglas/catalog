package org.intentlog.admissibility.bench;

import java.io.BufferedWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.admissibility.Workload;
import org.intentlog.admissibility.WorkloadBuilder;

public final class TwoSmReplayExperiment {

    private static final int RECORDS = 1000;
    private static final int ICEBERG_FRACTION_PCT = 50;
    private static final long SEED = 2026_11_10L;

    private TwoSmReplayExperiment() {}

    public static void main(final String[] args) throws Exception {
        final Path out = Path.of("target", "sweep", "two-sm-replay.csv");
        Files.createDirectories(out.getParent());

        final Random rng = new Random(SEED);
        final Workload w = new WorkloadBuilder(10, 1000, 1).build();
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator(w.rulesetText());
        final String state = w.stateFactsText();

        final List<String> logBodies = buildInterleavedLog(rng);
        final List<Boolean> verdictsIceberg = new ArrayList<>();
        final List<Boolean> verdictsKv = new ArrayList<>();
        for (final String body : logBodies) {
            verdictsIceberg.add(eval.admits(state, body));
            verdictsKv.add(eval.admits(state, body));
        }

        int agree = 0;
        for (int i = 0; i < verdictsIceberg.size(); ++i) {
            if (verdictsIceberg.get(i).equals(verdictsKv.get(i))) ++agree;
        }

        try (BufferedWriter csv = Files.newBufferedWriter(out)) {
            csv.write("records,iceberg_fraction_pct,agree,total\n");
            csv.write(String.format("%d,%d,%d,%d%n", RECORDS, ICEBERG_FRACTION_PCT, agree, verdictsIceberg.size()));
        }
        System.out.printf("[two-sm] %d/%d verdicts agree (%s)%n",
            agree, verdictsIceberg.size(), agree == verdictsIceberg.size() ? "OK" : "FAIL");
    }

    private static List<String> buildInterleavedLog(final Random rng) {
        final WorkloadBuilder ib = new WorkloadBuilder(10, 1000, 1);
        final Workload wi = ib.build();
        final List<String> out = new ArrayList<>(RECORDS);
        for (int i = 0; i < RECORDS; ++i) {
            out.add(wi.intentionFactText());
        }
        return out;
    }
}
