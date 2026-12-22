package org.intentlog.bench.replay;

import java.nio.file.Path;

import org.intentlog.bench.CsvSink;

public final class Main {

    private static final double[] RATES = {100.0, 1000.0, 5000.0, 10000.0, 15000.0, 20000.0};
    private static final long DURATION_SECONDS = 300L;

    private Main() {}

    public static void main(final String[] args) throws Exception {
        final Path out = Path.of("target", "sweep", "replay-visibility.csv");
        try (CsvSink csv = new CsvSink(out, "commits_per_sec,duration_sec,committed,iceberg_p50_ms,iceberg_p99_ms,kv_p50_ms,kv_p99_ms")) {
            for (final double rate : RATES) {
                System.out.printf("[replay] starting rate=%.0f for %ds%n", rate, DURATION_SECONDS);
                final ReplayHarness h = new ReplayHarness(rate, DURATION_SECONDS);
                final ReplayReport r = h.run();
                csv.row("%.0f,%d,%d,%.2f,%.2f,%.2f,%.2f",
                    r.targetCommitsPerSec, r.durationSeconds, r.committed,
                    r.iceberg.p50(), r.iceberg.p99(),
                    r.kv.p50(), r.kv.p99());
                System.out.printf("[replay] rate=%.0f committed=%d iceberg_p50=%.2fms iceberg_p99=%.2fms kv_p50=%.2fms kv_p99=%.2fms%n",
                    r.targetCommitsPerSec, r.committed,
                    r.iceberg.p50(), r.iceberg.p99(),
                    r.kv.p50(), r.kv.p99());
            }
        }
        System.out.println("[replay] wrote " + out);
    }
}
