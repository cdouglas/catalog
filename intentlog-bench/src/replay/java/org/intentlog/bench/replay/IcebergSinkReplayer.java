package org.intentlog.bench.replay;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.bench.Clock;
import org.intentlog.bench.Histogram;

public final class IcebergSinkReplayer implements Runnable {

    private final CatalogLogAppender log;
    private final AdmissibilityEvaluator eval;
    private final String stateFacts;
    private final Histogram visibilityMs;
    private final long stopAtNanos;
    private volatile boolean sink;

    public IcebergSinkReplayer(final CatalogLogAppender log,
                               final AdmissibilityEvaluator eval,
                               final String stateFacts,
                               final long stopAtNanos) {
        this.log = log;
        this.eval = eval;
        this.stateFacts = stateFacts;
        this.visibilityMs = new Histogram(10_000);
        this.stopAtNanos = stopAtNanos;
    }

    @Override
    public void run() {
        int cursor = 0;
        while (Clock.nowNanos() < stopAtNanos) {
            final CatalogLogAppender.Entry e = log.entryAt(cursor);
            if (e == null) {
                Thread.onSpinWait();
                continue;
            }
            sink = eval.admits(stateFacts, e.intentionFactText) ^ sink;
            final long verdictNanos = Clock.nowNanos();
            visibilityMs.record((verdictNanos - e.commitNanos) / 1e6);
            cursor++;
        }
    }

    public Histogram visibility() { return visibilityMs; }
}
