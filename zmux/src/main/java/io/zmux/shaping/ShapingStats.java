package io.zmux.shaping;

import java.time.Duration;
import java.util.Map;

/** Cumulative shaping counters for one session direction. Byte counters are unsigned and saturating. */
public record ShapingStats(long wireSpent, Duration stallSpent, Duration maxAddedDelay, long earnedBytes, OverheadMeters overhead,
                           long injectionAcceptedBytes, long injectionSentBytes, InjectionStats injection,
                           Map<RuntimeReason, Long> reasons,
                           long clamped, long faults, long handshakeUnplanned,
                           long recordSplits, long recordSplitRejectedOverheadLimit, GrantStats grants) {
    public static final ShapingStats ZERO = new ShapingStats(
            0, Duration.ZERO, Duration.ZERO, 0, null, 0, 0, InjectionStats.ZERO, Map.of(), 0, 0, 0, 0, 0, GrantStats.ZERO);

    public ShapingStats {
        reasons = Map.copyOf(reasons);
    }

}
