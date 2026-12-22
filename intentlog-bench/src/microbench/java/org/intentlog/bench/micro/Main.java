package org.intentlog.bench.micro;

public final class Main {

    private Main() {}

    public static void main(final String[] args) throws Exception {
        System.out.println("=== M1: ClosureSizeSweep ===");
        ClosureSizeSweep.main(args);
        System.out.println();
        System.out.println("=== M1: AdmitCostSweep ===");
        AdmitCostSweep.main(args);
    }
}
