package org.intentlog.bench.micro;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

public final class AdmitCostSweepTest {

    public static void main(final String[] args) throws Exception {
        AdmitCostSweep.main(new String[0]);
        final Path out = Path.of("target", "sweep", "admit-cost.csv");
        if (!Files.exists(out)) {
            System.err.println("FAIL: admit-cost.csv does not exist");
            System.exit(1);
        }
        final List<String> lines = Files.readAllLines(out);
        if (lines.size() != 6) {
            System.err.println("FAIL: expected 6 lines (header + 5 rows), got " + lines.size());
            System.exit(1);
        }
        if (!lines.get(0).equals("rulebase_size,ms_per_admit_on,ms_per_admit_off,speedup")) {
            System.err.println("FAIL: unexpected header: " + lines.get(0));
            System.exit(1);
        }
        for (int i = 1; i < lines.size(); i++) {
            final String[] cols = lines.get(i).split(",");
            if (cols.length != 4) {
                System.err.println("FAIL: row " + i + " has " + cols.length + " cols, expected 4");
                System.exit(1);
            }
            final double on = Double.parseDouble(cols[1]);
            final double off = Double.parseDouble(cols[2]);
            final double speedup = Double.parseDouble(cols[3]);
            if (!Double.isFinite(on) || !Double.isFinite(off) || !Double.isFinite(speedup)) {
                System.err.println("FAIL: row " + i + " has non-finite value");
                System.exit(1);
            }
            if (on <= 0.0 || off <= 0.0) {
                System.err.println("FAIL: row " + i + " has non-positive cost");
                System.exit(1);
            }
        }
        final String lastRow = lines.get(lines.size() - 1);
        final String[] lastCols = lastRow.split(",");
        final int lastSize = Integer.parseInt(lastCols[0]);
        final double lastSpeedup = Double.parseDouble(lastCols[3]);
        if (lastSize >= 5000 && lastSpeedup < 0.8) {
            System.err.println("FAIL: at rulebase=" + lastSize + " speedup=" + lastSpeedup + " indicates selector-index regression");
            System.exit(1);
        }
        System.out.println("PASS: AdmitCostSweepTest");
    }
}
