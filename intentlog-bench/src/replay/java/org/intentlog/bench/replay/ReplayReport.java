package org.intentlog.bench.replay;

import org.intentlog.bench.Histogram;

public final class ReplayReport {

    public final double targetCommitsPerSec;
    public final long durationSeconds;
    public final Histogram iceberg;
    public final Histogram kv;
    public final int committed;

    public ReplayReport(final double targetCommitsPerSec,
                        final long durationSeconds,
                        final Histogram iceberg,
                        final Histogram kv,
                        final int committed) {
        this.targetCommitsPerSec = targetCommitsPerSec;
        this.durationSeconds = durationSeconds;
        this.iceberg = iceberg;
        this.kv = kv;
        this.committed = committed;
    }
}
