package ais.speedjump;

import java.io.Serializable;
import java.time.Duration;

/**
 * Tuning knobs for {@link UnplausibleSpeedDetector}. All thresholds in knots,
 * distances in meters, durations in milliseconds.
 */
public class SpeedJumpConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Absolute upper bound; anything above is always a jump, regardless of history. */
    public double hardMaxSpeedKnots = 1000.0;

    /**
     * Assumed worst-case GPS error of a single fix. Both fixes of a pair may be
     * off by this much, so 2x this value is subtracted from the travelled
     * distance before deriving the speed ("provable speed").
     */
    public double gpsErrorMeters = 100.0;

    /** Speeds below this do not enter the history (anchored / moored vessels). */
    public double minSpeedKnots = 1.0;

    /** Number of speed samples kept per vessel. */
    public int historySize = 50;

    /** Minimum number of samples before the adaptive threshold is trusted. */
    public int minSamplesForAdaptive = 10;

    /** Outlier fence factor: threshold = Q3 + iqrFactor * IQR. */
    public double iqrFactor = 2.5;

    /**
     * Lower bound for the adaptive threshold. Prevents flagging a normal
     * sprint of a vessel whose history is uniformly slow (tiny IQR).
     */
    public double adaptiveFloorKnots = 20.0;

    /**
     * Minimum time baseline between two history samples. Sampling over a
     * longer baseline dilutes GPS noise and decouples the statistics from the
     * AIS reporting rate.
     */
    public long sampleIntervalMs = Duration.ofSeconds(60).toMillis();

    /**
     * If the gap between two samples exceeds this, the average speed over the
     * gap is meaningless and the sampling baseline is restarted instead.
     */
    public long maxSampleGapMs = Duration.ofMinutes(10).toMillis();

    /**
     * After this many consecutive implausible points the detector re-syncs to
     * the new position (the old anchor was likely the outlier, or the vessel
     * genuinely relocated during a reception gap).
     */
    public int maxConsecutiveJumps = 3;

    /** TTL after which per-vessel state is dropped when no updates arrive. */
    public long stateTtlMs = Duration.ofHours(48).toMillis();
}
