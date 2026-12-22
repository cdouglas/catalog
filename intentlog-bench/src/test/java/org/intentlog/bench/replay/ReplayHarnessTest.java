package org.intentlog.bench.replay;

import org.intentlog.bench.Histogram;

public final class ReplayHarnessTest {

    public static void main(final String[] args) throws Exception {
        final ReplayHarness h = new ReplayHarness(100.0, 5L);
        final ReplayReport r = h.run();
        if (r.committed < 100) {
            System.err.println("FAIL: expected at least 100 committed, got " + r.committed);
            System.exit(1);
        }
        final Histogram ice = r.iceberg;
        final Histogram kv = r.kv;
        if (ice.count() == 0 || kv.count() == 0) {
            System.err.println("FAIL: a sink recorded zero verdicts");
            System.exit(1);
        }
        if (!Double.isFinite(ice.p50()) || !Double.isFinite(kv.p50())) {
            System.err.println("FAIL: p50 non-finite");
            System.exit(1);
        }
        if (ice.p50() < 0.0 || kv.p50() < 0.0) {
            System.err.println("FAIL: negative p50");
            System.exit(1);
        }
        System.out.println("PASS: ReplayHarnessTest (committed=" + r.committed + " ice_p50=" + ice.p50() + " kv_p50=" + kv.p50() + ")");
    }
}
