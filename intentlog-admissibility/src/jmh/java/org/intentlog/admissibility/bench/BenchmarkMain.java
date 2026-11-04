package org.intentlog.admissibility.bench;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.admissibility.Workload;
import org.intentlog.admissibility.WorkloadBuilder;

/**
 * Programmatic driver for the admissibility-cost sweep. Instead of a single
 * JMH run that only writes its JSON report after all 12 points finish, this
 * runner measures each point independently and flushes a CSV row to disk the
 * moment it finishes.
 */
public final class BenchmarkMain {

    private static final int[] RULESET_SIZES = {10, 100, 1000};
    private static final int[] STATE_SIZES = {100, 10000};
    private static final int[] K_VALUES = {1, 3};

    private static final int WARMUP_OPS = 2;
    private static final int MEASUREMENT_OPS = 5;

    /** Keeps verdicts reachable so the JIT cannot elide the admissibility call. */
    private static volatile boolean sink;

    private BenchmarkMain() {}

    public static void main(final String[] args) throws Exception {
        final Path outDir = Path.of("target", "sweep");
        Files.createDirectories(outDir);
        run(outDir.resolve("admissibility-sweep.json").toString(),
            outDir.resolve("admissibility-sweep.csv").toString());
    }

    public static void run(final String jsonOut, final String csvOut) throws Exception {
        final Path jsonPath = Path.of(jsonOut).toAbsolutePath();
        final Path csvPath = Path.of(csvOut).toAbsolutePath();
        Files.createDirectories(jsonPath.getParent());
        Files.createDirectories(csvPath.getParent());

        try (BufferedWriter csv = Files.newBufferedWriter(csvPath)) {
            csv.write("rulesetSize,catalogStateSize,rulesPerIntention,mean_us,p50_us,p99_us,p999_us,samples\n");
            csv.flush();
            try (BufferedWriter json = Files.newBufferedWriter(jsonPath)) {
                json.write("[\n");
                boolean first = true;
                for (final int rs : RULESET_SIZES) {
                    for (final int cs : STATE_SIZES) {
                        for (final int k : K_VALUES) {
                            final Row row = measurePoint(rs, cs, k);
                            final String csvLine = String.format(
                                "%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%d%n",
                                rs, cs, k, row.mean, row.p50, row.p99, row.p999, row.samples);
                            csv.write(csvLine);
                            csv.flush();
                            if (!first) {
                                json.write(",\n");
                            }
                            first = false;
                            json.write(row.toJson());
                            json.flush();
                            // Mirror to stdout so a tailing operator sees progress even if the file is buffered elsewhere.
                            System.out.print("[sweep] " + csvLine);
                        }
                    }
                }
                json.write("\n]\n");
            }
        }
        writeMeta(csvPath.getParent());
    }

    private static Row measurePoint(final int rulesetSize, final int catalogStateSize, final int rulesPerIntention) {
        final Workload w = new WorkloadBuilder(rulesetSize, catalogStateSize, rulesPerIntention).build();
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator(w.rulesetText());
        final String state = w.stateFactsText();
        final String intention = w.intentionFactText();

        // Warmup — ignore timings, just prime the JIT and caches.
        for (int i = 0; i < WARMUP_OPS; ++i) {
            eval.admits(state, intention);
        }

        final List<Long> samplesNs = new ArrayList<>();
        for (int i = 0; i < MEASUREMENT_OPS; ++i) {
            final long t0 = System.nanoTime();
            final boolean verdict = eval.admits(state, intention);
            final long t1 = System.nanoTime();
            samplesNs.add(t1 - t0);
            sink = verdict ^ sink;
        }

        return Row.of(rulesetSize, catalogStateSize, rulesPerIntention, samplesNs);
    }

    private static void writeMeta(final Path dir) throws IOException {
        String sha = "unknown";
        try {
            final Process p = new ProcessBuilder("git", "rev-parse", "HEAD").redirectErrorStream(true).start();
            final String out = new String(p.getInputStream().readAllBytes()).trim();
            if (p.waitFor() == 0 && !out.isEmpty()) {
                sha = out;
            }
        } catch (final Exception ignored) {
            // Harness lacks git; leave sha=unknown.
        }
        Files.writeString(dir.resolve("admissibility-sweep-meta.txt"),
            "branch_sha=" + sha + "\n", StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    /** One finished sweep point. */
    private record Row(int rulesetSize, int catalogStateSize, int rulesPerIntention,
                        double mean, double p50, double p99, double p999, int samples) {

        static Row of(final int rs, final int cs, final int k, final List<Long> samplesNs) {
            if (samplesNs.isEmpty()) {
                return new Row(rs, cs, k, Double.NaN, Double.NaN, Double.NaN, Double.NaN, 0);
            }
            Collections.sort(samplesNs);
            double sum = 0.0;
            for (final long v : samplesNs) {
                sum += v;
            }
            final double mean = sum / samplesNs.size() / 1_000.0;
            return new Row(rs, cs, k, mean,
                percentile(samplesNs, 0.50),
                percentile(samplesNs, 0.99),
                percentile(samplesNs, 0.999),
                samplesNs.size());
        }

        private static double percentile(final List<Long> sortedNs, final double q) {
            if (sortedNs.isEmpty()) return Double.NaN;
            final int idx = (int) Math.min(sortedNs.size() - 1, Math.round(q * (sortedNs.size() - 1)));
            return sortedNs.get(idx) / 1_000.0;
        }

        String toJson() {
            return String.format(
                "  {\"rulesetSize\":%d,\"catalogStateSize\":%d,\"rulesPerIntention\":%d,"
                    + "\"mean_us\":%.3f,\"p50_us\":%.3f,\"p99_us\":%.3f,\"p999_us\":%.3f,\"samples\":%d}",
                rulesetSize, catalogStateSize, rulesPerIntention, mean, p50, p99, p999, samples);
        }
    }
}
