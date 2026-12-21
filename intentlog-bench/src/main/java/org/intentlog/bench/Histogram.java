package org.intentlog.bench;

import java.util.Arrays;

public final class Histogram {

    private double[] samples;
    private int count;

    public Histogram(final int initialCapacity) {
        this.samples = new double[Math.max(16, initialCapacity)];
        this.count = 0;
    }

    public void record(final double valueMs) {
        if (count == samples.length) {
            samples = Arrays.copyOf(samples, samples.length * 2);
        }
        samples[count++] = valueMs;
    }

    // Sort is O(n log n); call at summary time, not in a hot loop.
    public double percentile(final double p) {
        if (count == 0) return Double.NaN;
        final double[] sorted = Arrays.copyOf(samples, count);
        Arrays.sort(sorted);
        final int idx = (int) Math.min(count - 1, Math.max(0, Math.ceil(p * count) - 1));
        return sorted[idx];
    }

    public double p50() { return percentile(0.50); }
    public double p99() { return percentile(0.99); }

    public int count() { return count; }

    public double min() {
        if (count == 0) return Double.NaN;
        double m = samples[0];
        for (int i = 1; i < count; i++) if (samples[i] < m) m = samples[i];
        return m;
    }

    public double max() {
        if (count == 0) return Double.NaN;
        double m = samples[0];
        for (int i = 1; i < count; i++) if (samples[i] > m) m = samples[i];
        return m;
    }
}
