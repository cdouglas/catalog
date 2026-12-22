package org.intentlog.bench.replay;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.intentlog.bench.Clock;
import org.intentlog.bench.RateController;

public final class CatalogLogAppender {

    public static final class Entry {
        public final int position;
        public final String intentionFactText;
        public final long commitNanos;

        public Entry(final int position, final String intentionFactText, final long commitNanos) {
            this.position = position;
            this.intentionFactText = intentionFactText;
            this.commitNanos = commitNanos;
        }
    }

    private final List<Entry> log = new ArrayList<>();
    private final AtomicInteger high = new AtomicInteger(0);
    private final IntentionWorkload workload;
    private final double targetCommitsPerSec;
    private final long durationNanos;

    public CatalogLogAppender(final IntentionWorkload workload,
                              final double targetCommitsPerSec,
                              final long durationSeconds) {
        this.workload = workload;
        this.targetCommitsPerSec = targetCommitsPerSec;
        this.durationNanos = durationSeconds * 1_000_000_000L;
    }

    public void run() {
        final RateController rate = new RateController(targetCommitsPerSec);
        final long end = Clock.nowNanos() + durationNanos;
        int pos = 0;
        while (Clock.nowNanos() < end) {
            final long commitNanos = Clock.nowNanos();
            final Entry e = new Entry(pos, workload.nextIntentionFactText(), commitNanos);
            synchronized (log) {
                log.add(e);
                high.set(++pos);
            }
            rate.waitForNext();
        }
    }

    public Entry entryAt(final int position) {
        synchronized (log) {
            if (position >= log.size()) return null;
            return log.get(position);
        }
    }

    public int highWatermark() {
        return high.get();
    }

    public int size() {
        synchronized (log) { return log.size(); }
    }
}
