package org.intentlog.bench;

public final class Clock {

    private Clock() {}

    public static long nowNanos() {
        return System.nanoTime();
    }

    public static double elapsedMs(final long startNanos) {
        return (System.nanoTime() - startNanos) / 1e6;
    }

    public static double elapsedMsPerOp(final long startNanos, final int ops) {
        return (System.nanoTime() - startNanos) / 1e6 / (double) ops;
    }
}
