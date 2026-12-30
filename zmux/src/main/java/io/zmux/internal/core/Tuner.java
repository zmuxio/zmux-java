package io.zmux.internal.core;

import java.util.Arrays;

/** Arrival intervals and full-window delivery evidence for one receive scope. */
final class Tuner {
    static final int K = 4;
    static final long RATE_FLOOR = Time.MILLISECOND;

    // Two objects, three arrays and rounded space for scalar fields and references.
    private static final int HEADER = 24;
    static final long CHARGE = 5L * HEADER + 24L * Long.BYTES
            + 4L * (Double.BYTES + Long.BYTES) + 8L * Double.BYTES;

    final DeliveryEvidence delivery = new DeliveryEvidence();
    private final double[] rates = new double[4];
    private final long[] rttSeen = new long[4];
    private int rttSeenMask, idx;
    private long t0, off0;
    private long lastTime = Long.MIN_VALUE;
    private boolean started;
    private long path, pressure;

    private WindowTuner owner;

    static Tuner create(WindowTuner owner) {
        if (!owner.reserve()) return null;
        var scope = new Tuner();
        scope.owner = owner;
        return scope;
    }

    void close() {
        if (owner != null) owner.release(this);
        owner = null;
    }

    void synchronize(long currentPath, long sequence) {
        if (path == currentPath && pressure == sequence) return;
        if (path != currentPath) clearIntervals();
        path = currentPath;
        pressure = sequence;
        delivery.reset();
    }

    void resetScope() {
        clearIntervals();
        delivery.reset();
    }

    private void clearIntervals() {
        Arrays.fill(rates, 0);
        rttSeenMask = 0;
        started = false;
    }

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

    /** Multipath: the minimum RTT of the input pipes during the current interval, or -1 if unknown. */
    private void seenRtt(long d) {
        if (d < 0) return;
        int mask = 1 << idx;
        if ((rttSeenMask & mask) == 0 || d > rttSeen[idx]) rttSeen[idx] = d;
        rttSeenMask |= mask;
    }

    /** The scope RTT a rate interval spans, as the scope's samples give it. */
    interface Span {
        long interval(Tuner t);
    }

    void data(long previous, long off, long bytes, long pipe, long now, long window, Span span) {
        if (bytes <= 0 || now < lastTime) return;
        if ((started || rttSeenMask != 0) && Time.sub(now, lastTime) / span.interval(this) >= rates.length)
            clearIntervals();
        lastTime = now;
        seenRtt(pipe);
        if (off <= previous) return; // A gap fill only contributes path evidence.
        delivery.data(now, off, bytes, window);
        if (started) {
            long elapsed = Time.sub(now, t0);
            if (elapsed < span.interval(this)) return;
            idx = (idx + 1) % rates.length;
            rates[idx] = (off - off0) * 1e9 / elapsed;
            rttSeenMask &= ~(1 << idx);
        }
        started = true;
        t0 = now;
        off0 = off;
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
