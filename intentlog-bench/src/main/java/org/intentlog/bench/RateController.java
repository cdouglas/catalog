package org.intentlog.bench;

import java.util.concurrent.locks.LockSupport;

public final class RateController {

    private final long periodNanos;
    private long nextDeadlineNanos;

    public RateController(final double targetOpsPerSec) {
        if (targetOpsPerSec <= 0.0) {
            throw new IllegalArgumentException("targetOpsPerSec must be positive");
        }
        this.periodNanos = (long) (1_000_000_000.0 / targetOpsPerSec);
        this.nextDeadlineNanos = System.nanoTime() + periodNanos;
    }

    // When the caller falls behind, drop missed periods rather than
    // firing a tight catch-up burst; this keeps measured rate close
    // to target under overload.
    public void waitForNext() {
        long now = System.nanoTime();
        long remaining = nextDeadlineNanos - now;
        if (remaining <= 0L) {
            nextDeadlineNanos = now + periodNanos;
            return;
        }
        while (remaining > 0L) {
            if (remaining > 1_000_000L) {
                LockSupport.parkNanos(remaining - 500_000L);
            } else {
                Thread.onSpinWait();
            }
            now = System.nanoTime();
            remaining = nextDeadlineNanos - now;
        }
        nextDeadlineNanos += periodNanos;
    }

    public long periodNanos() {
        return periodNanos;
    }
}
