package io.zmux.internal.core;

/** RFC 9002 Section 5 with a 300 s minimum filter. */
final class RttEstimator {
    /** The round-trip time assumed before any sample (RFC 9002 Section 6.2.2). */
    static final long INITIAL = 333 * Time.MILLISECOND;

    private boolean has;
    boolean has() { return has; }
    private long smoothed;
    long smoothed() { return smoothed; }
    private long rttvar;
    long rttvar() { return rttvar; }
    /** Excess of four positive minima. Division avoids overflowing 4*m. */
    boolean severe(long adjusted) {
        return has && min > 0 && adjusted >= min && (adjusted - min) / 4 >= min;
    }
    boolean inflated() { return severe(smoothed); }

    private long min;
    long min() { return min; }
    private long minAt;
    long minAt() { return minAt; }
    private long sampledAt;
    long sampledAt() { return sampledAt; }
    private long latest;
    long latest() { return latest; }

    // floor(((n-1)*previous + sample)/n) without an overflowing intermediate.
    private static long weighted(long previous, long sample, int n) {
        long difference = sample - previous;
        long increment = difference / n;
        return previous + increment - (difference % n < 0 ? 1 : 0);
    }

    /** Sets the estimate before any sample (RFC 9002 Section 5.3). */
    void initial(long d) {
        smoothed = d;
        rttvar = d / 2;
    }

    /**
     * Takes one sample and returns the adjusted value. A quiet sample (taken while a multipath session is quiet)
     * enters the minimum only when there is none yet.
     */
    long update(long sample, long ackDelay, long maxAckDelay, long now, boolean quiet) {
        latest = sample;
        sampledAt = now;
        if (!has) {
            has = true;
            min = sample;
            minAt = now;
            smoothed = sample;
            rttvar = sample / 2;
            return sample;
        }
        if (!quiet && (sample <= min || Time.sub(now, minAt) > CoreConfig.MIN_RTT_WINDOW)) {
            min = sample;
            minAt = now;
        }
        long adj = sample;
        long ad = Math.min(ackDelay, maxAckDelay);
        if (sample - ad >= min) adj = sample - ad;
        long d = Math.abs(smoothed - adj);
        rttvar = weighted(rttvar, d, 4);
        smoothed = weighted(smoothed, adj, 8);
        return adj;
    }
}
