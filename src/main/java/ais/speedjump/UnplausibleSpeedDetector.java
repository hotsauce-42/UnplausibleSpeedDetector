package ais.speedjump;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Detects implausible jumps in AIS position streams via the speed implied by
 * consecutive fixes. Keyed by MMSI; input must be timestamp-ascending per key.
 *
 * <p>Detection principle: the distance between the last accepted fix and the
 * current one is reduced by twice the assumed GPS error (both fixes may be
 * off), yielding the minimum speed the vessel provably had. That "provable
 * speed" is compared against the lower of a hard absolute limit and an
 * adaptive per-vessel limit (Q3 + iqrFactor * IQR over the last N valid speed
 * samples).
 *
 * <p>A flagged fix does <em>not</em> advance the anchor, so a single outlier
 * cannot poison the reference position. After {@code maxConsecutiveJumps}
 * flagged fixes in a row the detector re-syncs to the new position instead of
 * flagging forever (the anchor itself was probably the outlier, or the vessel
 * actually relocated during a reception gap).
 */
public class UnplausibleSpeedDetector
        extends KeyedProcessFunction<Long, AisPresence, UnplausibleSpeedEvent> {

    private final SpeedJumpConfig cfg;

    /** Last plausible fix; reference point ("anchor") for jump detection. */
    private transient ValueState<TrackPoint> anchorState;
    /** Baseline fix for speed sampling; advanced at most every sampleIntervalMs. */
    private transient ValueState<TrackPoint> sampleBaselineState;
    private transient ValueState<SpeedHistory> historyState;
    private transient ValueState<Integer> consecutiveJumpsState;

    public UnplausibleSpeedDetector(SpeedJumpConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public void open(OpenContext openContext) {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(Duration.ofMillis(cfg.stateTtlMs))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        anchorState = getRuntimeContext().getState(withTtl(
                new ValueStateDescriptor<>("anchor", TrackPoint.class), ttl));
        sampleBaselineState = getRuntimeContext().getState(withTtl(
                new ValueStateDescriptor<>("sampleBaseline", TrackPoint.class), ttl));
        historyState = getRuntimeContext().getState(withTtl(
                new ValueStateDescriptor<>("speedHistory", SpeedHistory.class), ttl));
        consecutiveJumpsState = getRuntimeContext().getState(withTtl(
                new ValueStateDescriptor<>("consecutiveJumps", Integer.class), ttl));
    }

    private static <T> ValueStateDescriptor<T> withTtl(ValueStateDescriptor<T> desc,
                                                       StateTtlConfig ttl) {
        desc.enableTimeToLive(ttl);
        return desc;
    }

    @Override
    public void processElement(AisPresence pos, Context ctx,
                               Collector<UnplausibleSpeedEvent> out) throws Exception {
        final double lat = pos.getLatitude();
        final double lon = pos.getLongitude();
        final long ts = pos.getTimestamp();

        if (!isValidCoordinate(lat, lon)) {
            return;
        }

        TrackPoint anchor = anchorState.value();
        if (anchor == null) {
            acceptFix(lat, lon, ts);
            return;
        }

        long dtMs = ts - anchor.timestamp;
        if (dtMs <= 0) {
            // duplicate or out-of-order fix; no reliable speed can be derived
            return;
        }

        double distM = GeoUtils.haversineMeters(anchor.latitude, anchor.longitude, lat, lon);
        double provableDistM = Math.max(0.0, distM - 2 * cfg.gpsErrorMeters);
        double provableSpeedKn = GeoUtils.toKnots(provableDistM, dtMs);

        if (provableSpeedKn > currentThresholdKnots()) {
            out.collect(new UnplausibleSpeedEvent(ctx.getCurrentKey(), ts, lat, lon));

            Integer jumps = consecutiveJumpsState.value();
            int consecutive = (jumps == null ? 0 : jumps) + 1;
            if (consecutive >= cfg.maxConsecutiveJumps) {
                // Re-sync: accept the new position as reality and restart the
                // sampling baseline; keep the speed history, it is still the
                // same vessel.
                consecutiveJumpsState.update(0);
                anchorState.update(new TrackPoint(lat, lon, ts));
                sampleBaselineState.clear();
            } else {
                consecutiveJumpsState.update(consecutive);
            }
        } else {
            consecutiveJumpsState.update(0);
            acceptFix(lat, lon, ts);
        }
    }

    private void acceptFix(double lat, double lon, long ts) throws Exception {
        anchorState.update(new TrackPoint(lat, lon, ts));
        updateSpeedHistory(lat, lon, ts);
    }

    /**
     * Speed samples are taken over a baseline of at least sampleIntervalMs
     * (not per message) so that GPS noise is diluted and the statistics do not
     * depend on the AIS reporting rate. Only accepted (plausible) fixes reach
     * this method, so jump speeds never contaminate the history.
     */
    private void updateSpeedHistory(double lat, double lon, long ts) throws Exception {
        TrackPoint baseline = sampleBaselineState.value();
        if (baseline == null) {
            sampleBaselineState.update(new TrackPoint(lat, lon, ts));
            return;
        }

        long dtMs = ts - baseline.timestamp;
        if (dtMs < cfg.sampleIntervalMs) {
            return;
        }
        sampleBaselineState.update(new TrackPoint(lat, lon, ts));
        if (dtMs > cfg.maxSampleGapMs) {
            // average speed over a long reception gap is meaningless
            return;
        }

        double distM = GeoUtils.haversineMeters(baseline.latitude, baseline.longitude, lat, lon);
        double speedKn = GeoUtils.toKnots(distM, dtMs);
        if (speedKn < cfg.minSpeedKnots) {
            // moored / anchored; must not drag the adaptive threshold to ~0
            return;
        }

        SpeedHistory history = historyState.value();
        if (history == null) {
            history = new SpeedHistory(cfg.historySize);
        }
        history.add(speedKn);
        historyState.update(history);
    }

    private double currentThresholdKnots() throws Exception {
        SpeedHistory history = historyState.value();
        if (history == null || history.size() < cfg.minSamplesForAdaptive) {
            return cfg.hardMaxSpeedKnots;
        }
        double adaptive = Math.max(history.robustMaxKnots(cfg.iqrFactor), cfg.adaptiveFloorKnots);
        return Math.min(adaptive, cfg.hardMaxSpeedKnots);
    }

    private static boolean isValidCoordinate(double lat, double lon) {
        // 91/181 are the AIS "not available" markers; 0/0 is common GPS garbage
        return lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180
                && !(lat == 0.0 && lon == 0.0);
    }
}
