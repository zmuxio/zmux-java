package io.zmux.carrier;

import java.util.List;

/**
 * A dated cumulative byte counter of one generation at a provider's boundary.
 *
 * @param atNanos the actual observation time in the {@link System#nanoTime()} domain
 * @param generation the counter generation, an unsigned value where 0 means "not observed" and is no valid observation (the ledger
 *     rejects it); a reset of the provider's counter starts a new one
 * @param bytes the cumulative bytes of the generation
 * @param fromZero whether the provider attests that the generation started at zero, so its first sample counts in full
 *     instead of only establishing a baseline
 * @param finalCut whether the provider closed its coverage with this sample, including failed opens and teardowns
 * @param missingTraffic the billed traffic classes or intervals this observation does not cover
 */
public record PhysicalCounter(long atNanos, long generation, long bytes, boolean fromZero, boolean finalCut,
                              List<String> missingTraffic) {
    public PhysicalCounter {
        if (bytes < 0) throw new IllegalArgumentException("a counter has nonnegative bytes");
        missingTraffic = List.copyOf(missingTraffic);
    }

    /** An observation with no attestation, no final cut and no declared missing traffic. */
    public static PhysicalCounter cumulative(long atNanos, long generation, long bytes) {
        return new PhysicalCounter(atNanos, generation, bytes, false, false, List.of());
    }
}
