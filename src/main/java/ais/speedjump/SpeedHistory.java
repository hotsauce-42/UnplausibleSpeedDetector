package ais.speedjump;

import java.util.Arrays;

/**
 * Fixed-size ring buffer of the most recent valid speed samples of one vessel
 * (Flink POJO, kept as ValueState). Provides a robust per-vessel speed limit
 * based on Q3 + iqrFactor * IQR.
 */
public class SpeedHistory {

    public double[] values;
    public int nextIdx;
    public int count;

    public SpeedHistory() {
    }

    public SpeedHistory(int capacity) {
        this.values = new double[capacity];
    }

    public void add(double speedKnots) {
        values[nextIdx] = speedKnots;
        nextIdx = (nextIdx + 1) % values.length;
        count = Math.min(count + 1, values.length);
    }

    public int size() {
        return count;
    }

    /** Upper outlier fence over the buffered samples: Q3 + iqrFactor * (Q3 - Q1). */
    public double robustMaxKnots(double iqrFactor) {
        double[] sorted = Arrays.copyOf(values, count);
        Arrays.sort(sorted);
        double q1 = quantile(sorted, 0.25);
        double q3 = quantile(sorted, 0.75);
        return q3 + iqrFactor * (q3 - q1);
    }

    private static double quantile(double[] sorted, double q) {
        double pos = q * (sorted.length - 1);
        int lo = (int) Math.floor(pos);
        int hi = (int) Math.ceil(pos);
        double frac = pos - lo;
        return sorted[lo] + frac * (sorted[hi] - sorted[lo]);
    }
}
