package io.zmux.shaping;

/** Cumulative cover request outcomes. Counts are unsigned and saturating. */
public record InjectionStats(long injectionAcceptedRequests, long injectionTargetMetRequests,
                             long injectionRejectedDisabled, long injectionRejectedRateLimit,
                             long injectionRejectedClippedRoom, long injectionRejectedInsufficientCoverCredit,
                             long injectionRejectedOverheadLimit) {
    public static final InjectionStats ZERO = new InjectionStats(0, 0, 0, 0, 0, 0, 0);

    /** The sum of the five rejection reasons. */
    public long injectionRejectedRequests() {
        long total = 0;
        for (long count : new long[] {injectionRejectedDisabled, injectionRejectedRateLimit, injectionRejectedClippedRoom,
                injectionRejectedInsufficientCoverCredit, injectionRejectedOverheadLimit}) {
            long next = total + count;
            if (Long.compareUnsigned(next, total) < 0) return -1L;
            total = next;
        }
        return total;
    }
}
