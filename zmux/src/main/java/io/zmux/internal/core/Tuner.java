package io.zmux.internal.core;

import io.zmux.internal.util.Num;

/**
 * Receive-window auto-tuning state of one scope: the
 * arrival rate in the last intervals and the credit-loop samples awaiting their
 * first byte beyond the old limit.
 */
final class Tuner {
    static final int K = 4;
    static final long RATE_FLOOR = Time.MILLISECOND;
    static final int PENDING_MAX = 17;

    // Object and four intervals, plus the pending limit/time/delivery and flag arrays.
    // Round headers and flags up independently. Pay before any array initializer runs.
    private static final int HEADER = 24;
    static final long CHARGE = 32L * Long.BYTES + 10 * HEADER
            + K * (4 * Long.BYTES + Integer.BYTES)
            + 3 * PENDING_MAX * Long.BYTES + 2 * ((PENDING_MAX + 7) & ~7);

    private WindowTuner owner;

    static Tuner create(WindowTuner owner) {
        if (!owner.reserve()) return null;
        var scope = new Tuner();
        scope.owner = owner;
        return scope;
    }

    void close() {
        invalidate();
        if (owner != null) owner.release(this);
        owner = null;
    }

    private final double[] rates = new double[4];
    private final long[] rttSeen = new long[4];
    private int rttSeenMask;
    /**
     * Per interval, the smallest blocked credit-loop sample (-1 when absent): a round trip with none of
     * the scope's data queued at the sender, so a queue cannot raise it.
     */
    private final long[] loopSeen = {-1, -1, -1, -1};
    private int idx;
    private int n;
    private long t0;
    private long off0;
    private boolean started;
    private final long[] pendLimit = new long[PENDING_MAX];
    private final long[] pendSentAt = new long[PENDING_MAX];
    private final boolean[] pendBlocked = new boolean[PENDING_MAX];
    private final boolean[] exhausted = new boolean[PENDING_MAX];
    private final long[] deliveredAtSend = new long[PENDING_MAX];
    private long lastTime = Long.MIN_VALUE;
    private long delivered, fresh = -1;
    private int freshAt;
    private final long[] firstExhausted = {-1, -1, -1, -1};
    private final int[] crossings = new int[4];
    private long measurementStart, measurementBytes, measurementWindow, excludeThrough;
    private double lastRate, reference, best;
    private boolean validating, plateau;
    private long independent = Long.MIN_VALUE;
    private long evidence, epoch, generation;

    long generation() { return generation; }

    void synchronize(long current) {
        if (epoch == current) return;
        epoch = current;
        resetScope();
    }

    void resetScope() {
        invalidate();
        java.util.Arrays.fill(rates, 0);
        rttSeenMask = n = idx = 0;
        started = plateau = validating = false;
        reference = best = lastRate = 0;
        measurementWindow = measurementBytes = excludeThrough = 0;
        independent = Long.MIN_VALUE;
    }

    void expire(long now, Span span) {
        if (started && pn == 0 && Time.sub(now, lastTime) / Math.max(1, span.interval(this)) >= rates.length)
            resetScope();
    }
    private int ph;
    private int pn;

    /** Number of rate intervals measured. */
    int intervals() { return n; }

    /** The highest rate of the last intervals. */
    double maxRate() {
        double r = 0;
        for (double x : rates) r = Math.max(r, x);
        return r;
    }

    /** The highest input-pipe RTT seen in the last intervals; -1 when none. */
    long maxRttSeen() {
        long m = -1;
        for (int i = 0; i < rttSeen.length; i++) {
            if ((rttSeenMask & (1 << i)) != 0) m = Math.max(m, rttSeen[i]);
        }
        return m;
    }

    /** The smallest blocked credit-loop sample of the last intervals; -1 when none. */
    long minLoopSeen() {
        long m = -1;
        for (long v : loopSeen) if (v >= 0 && (m < 0 || v < m)) m = v;
        return m;
    }

    /** Multipath: the minimum RTT of the input pipes during the current interval, or -1 if unknown. */
    void seenRtt(long d) {
        if (d < 0) return;
        int mask = 1 << idx;
        if ((rttSeenMask & mask) == 0 || d > rttSeen[idx]) rttSeen[idx] = d;
        rttSeenMask |= mask;
    }

    /** The scope RTT a rate interval spans, as the scope's samples give it. */
    interface Span {
        long interval(Tuner t);
    }

    long evidence() { return evidence; }

    void invalidate() {
        generation++;
        fresh = -1;
        pn = 0;
        evidence++;
        java.util.Arrays.fill(firstExhausted, -1);
        java.util.Arrays.fill(crossings, 0);
        java.util.Arrays.fill(loopSeen, -1);
    }

    // Per-scope delivery uses coverage, never the width of a gap. A fill updates
    // the path set and delivered count but cannot cross a pending credit limit.
    void data(long previous, long off, long bytes, long pipe, long now, long window, MinFilter minimum, Span span) {
        if (bytes <= 0 || now < lastTime) return;
        expire(now, span);
        lastTime = now;
        seenRtt(pipe);
        delivered += bytes;
        if (window != measurementWindow) startMeasurement(window, 0, now);
        long count = Num.clamp(off - Math.max(previous, excludeThrough), 0, bytes);
        if (excludeThrough == 0) count = bytes;
        if (off > excludeThrough) excludeThrough = 0;
        if (count > 0) {
            measurementBytes += count;
            if (measurementBytes >= window) {
                long elapsed = Time.sub(now, measurementStart);
                if (elapsed > 0) {
                    lastRate = measurementBytes * 1e9 / elapsed;
                    if (validating || plateau) {
                        plateau = lastRate <= Math.max(reference, best);
                        if (!plateau) best = lastRate;
                        else invalidate();
                        validating = false;
                    }
                }
                // Consecutive windows include the wait for the next credit grant.
                measurementStart = now;
                measurementBytes = 0;
            }
        }
        if (off > previous) arrived(off, now, minimum, span);
    }

    private void startMeasurement(long window, long advertised, long now) {
        measurementWindow = window;
        measurementStart = now;
        measurementBytes = 0;
        excludeThrough = advertised;
        lastRate = 0;
    }

    void grew(long window, long advertised, boolean trial, long now) {
        if (trial) {
            validating = true;
            reference = lastRate;
        }
        startMeasurement(window, advertised, now);
        invalidate();
    }

    long proposal(long window, long base) {
        long duration = fresh;
        fresh = -1; // a refusal, including a predicate refusal, consumes this observation
        if (independent != base) {
            independent = base;
            plateau = validating = false;
            best = reference = 0;
        }
        if (duration <= 0 || n - freshAt >= rates.length || validating || plateau || lastRate <= 0) return window;
        long loop = Math.min(duration, minLoopSeen());
        if (loop <= Math.max(0, base)) return window;
        long delta = ConnFlow.updateThreshold(window);
        double bytes = maxRate() * loop / 1e9;
        if (bytes >= window - delta) return (long) (bytes * K);
        int count = 0;
        long first = delivered;
        for (int i = 0; i < rates.length; i++) {
            count += crossings[i];
            if (firstExhausted[i] >= 0) first = Math.min(first, firstExhausted[i]);
        }
        return count >= 2 && delivered - first >= window - delta ? window + delta : window;
    }

    void arrived(long off, long now, MinFilter loopMin, Span span) {
        if (now < lastTime) return;
        lastTime = now;
        if (pn > 0 && off > pendLimit[ph]) {
            fresh = -1;
            evidence++;
        }
        while (pn > 0) {
            int k = ph;
            if (off <= pendLimit[k]) break;
            if (pendBlocked[k] && now >= pendSentAt[k]) {
                long d = Time.sub(now, pendSentAt[k]);
                fresh = d;
                freshAt = n;
                if (exhausted[k]) {
                    if (firstExhausted[idx] < 0) firstExhausted[idx] = deliveredAtSend[k];
                    crossings[idx]++;
                }
                if (loopMin != null) loopMin.update(d, now);
                if (loopSeen[idx] < 0 || d < loopSeen[idx]) loopSeen[idx] = d;
            }
            ph = (ph + 1) % PENDING_MAX;
            pn--;
        }
        if (!started) {
            started = true;
            t0 = now;
            off0 = off;
            return;
        }
        long el = Time.sub(now, t0);
        if (el >= span.interval(this)) {
            idx = (idx + 1) % rates.length;
            rates[idx] = (off - off0) * 1e9 / el;
            rttSeenMask &= ~(1 << idx);
            loopSeen[idx] = -1;
            crossings[idx] = 0;
            firstExhausted[idx] = -1;
            n++;
            if (n - freshAt == rates.length) evidence++;
            t0 = now;
            off0 = off;
        }
    }

    /**
     * Freeze the evidence of blocking when credit leaves. Later data or BLOCKED frames
     * can still have been queued ahead of the first byte using the new credit.
     */
    void sent(long oldLimit, long highest, long blockSeen, long now) {
        if (now < lastTime) return;
        if (pn == PENDING_MAX) {
            ph = (ph + 1) % PENDING_MAX;
            pn--;
        }
        int k = (ph + pn) % PENDING_MAX;
        pendLimit[k] = oldLimit;
        pendSentAt[k] = now;
        deliveredAtSend[k] = delivered;
        exhausted[k] = highest == oldLimit;
        pendBlocked[k] = exhausted[k] || blockSeen == oldLimit;
        pn++;
    }

    /** A 300 s windowed minimum that keeps its value while no sample arrives. */
    static final class MinFilter {
        private long v;
        private long at;
        private boolean has;

        long value() { return v; }

        boolean has() { return has; }

        void clear() { has = false; }

        void update(long d, long now) {
            if (!has || d <= v || Time.sub(now, at) > 300 * Time.SECOND) {
                v = d;
                at = now;
                has = true;
            }
        }
    }
}
