package io.zmux.shaping;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Cumulative shaping counters for one session direction. Byte counters are unsigned and saturating.
 *
 * @param precision whether the direction's increments are accounted for exactly; a reading, not an admission input
 * @param accounts the readings of the budget's accounts by name; a pipe account reports the sum over its attachments,
 *     retired ones included
 * @param localAccounts the same for the accounts of the local limits
 * @param clippedBytes accompanying padding asked for and not admitted, counted when the unit is dispatched
 */
public record ShapingStats(Duration stallSpent, Duration maxAddedDelay, long earnedBytes, Precision precision,
                           Map<String, AccountStats> accounts, Map<String, AccountStats> localAccounts, long clippedBytes,
                           long injectionAcceptedBytes, long injectionSentBytes, InjectionStats injection,
                           Map<RuntimeReason, Long> reasons,
                           long clamped, long faults, long handshakeUnplanned,
                           long recordSplits, long recordSplitRejectedOverheadLimit) {
    /** Whether increments can be accounted for exactly. */
    public enum Precision {
        EXACT,
        /** A window account holds an unresolved estimate inside its window. */
        UNAVAILABLE
    }

    public static final ShapingStats ZERO = new ShapingStats(Duration.ZERO, Duration.ZERO, 0, Precision.EXACT, Map.of(), Map.of(), 0,
            0, 0, InjectionStats.ZERO, Map.of(), 0, 0, 0, 0, 0);

    public ShapingStats {
        reasons = Map.copyOf(reasons);
        accounts = Collections.unmodifiableMap(new LinkedHashMap<>(accounts));
        localAccounts = Collections.unmodifiableMap(new LinkedHashMap<>(localAccounts));
    }
}
