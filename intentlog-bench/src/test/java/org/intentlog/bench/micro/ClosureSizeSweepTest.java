package org.intentlog.bench.micro;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

public final class ClosureSizeSweepTest {

    public static void main(final String[] args) throws Exception {
        ClosureSizeSweep.main(new String[0]);
        final Path out = Path.of("target", "sweep", "closure.csv");
        if (!Files.exists(out)) {
            System.err.println("FAIL: closure.csv does not exist");
            System.exit(1);
        }
        final List<String> lines = Files.readAllLines(out);
        if (lines.size() != 6) {
            System.err.println("FAIL: expected 6 lines (header + 5 rows), got " + lines.size());
            System.exit(1);
        }
        if (!lines.get(0).equals("rulebase_size,closure_size,closure_ratio")) {
            System.err.println("FAIL: unexpected header: " + lines.get(0));
            System.exit(1);
        }
        for (int i = 1; i < lines.size(); i++) {
            final String[] cols = lines.get(i).split(",");
            if (cols.length != 3) {
                System.err.println("FAIL: row " + i + " has " + cols.length + " cols, expected 3");
                System.exit(1);
            }
            final int size = Integer.parseInt(cols[0]);
            final int closure = Integer.parseInt(cols[1]);
            final double ratio = Double.parseDouble(cols[2]);
            if (size <= 0 || closure <= 0 || ratio <= 0.0 || !Double.isFinite(ratio)) {
                System.err.println("FAIL: row " + i + " has nonpositive or non-finite value");
                System.exit(1);
            }
        }
        System.out.println("PASS: ClosureSizeSweepTest");
    }
}
