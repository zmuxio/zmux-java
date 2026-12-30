package io.zmux.internal.core;

import io.zmux.internal.util.Num;

import java.util.Arrays;

/** Sustained delivery over full windows, including waits for more credit. */
final class DeliveryEvidence {
    private static final int CHANGED_WINDOWS = 16;
    private static final int STEADY_WINDOWS = 64;
    private static final long CHANGED_PAUSE = Time.SECOND;
    private static final long STEADY_PAUSE = 10 * Time.SECOND;

    private final double[] rates = new double[8];
    private int next;
    private long window, cut, at, bytes;
    private int limited;
    private boolean settling, open, blocked;
    private long from, floor;
    private boolean validating, undo;
    private boolean paused;
    private long tried;
    private double plain;
    private int idle;

    boolean validating() { return validating; }
    boolean blocked() { return blocked; }
    double last() { return rates[(next + rates.length - 1) % rates.length]; }

    private double best() {
        double peak = 0;
        for (double rate : rates) peak = Math.max(peak, rate);
        return peak;
    }

    void data(long now, long off, long n, long w) {
        if (w == 0 || settling || off <= cut) return;
        if (window != w) {
            window = w;
            open = false;
            limited = 0;
        }
        if (!open) {
            // The first arrival took no measured time.
            open = true;
            start(now);
            return;
        }
        bytes += Math.min(n, off - cut);
        long elapsed = Time.sub(now, at);
        if (bytes < w || elapsed <= 0) return;
        double rate = bytes * 1e9 / elapsed;
        limited = blocked ? Math.min(2, limited + 1) : 0;
        start(now);
        double before = best();
        rates[next] = rate;
        next = (next + 1) % rates.length;
        if (validating) {
            validating = false;
            double gain = Math.min((double) (w - from) / from, 1) / 8;
            if (rate < before * (1 + gain)) {
                paused = undo = true;
                idle = 0;
                tried = now;
                plain = best();
            } else {
                // A gain with continued blocking warrants the next trial immediately.
                limited *= 2;
            }
        } else if (paused) {
            idle = Math.min(idle + 1, STEADY_WINDOWS);
            long since = Time.sub(now, tried);
            double peak = best();
            boolean changed = peak < plain * 3 / 4 || peak > plain * 5 / 4;
            if ((changed && idle >= CHANGED_WINDOWS && since >= CHANGED_PAUSE)
                    || (idle >= STEADY_WINDOWS && since >= STEADY_PAUSE)) paused = false;
        }
    }

    private void start(long now) {
        at = now;
        bytes = 0;
        blocked = false;
    }

    void outOfCredit(long limit) {
        if (!settling && limit >= cut) blocked = true;
    }

    void sent(long old, long limit, boolean exhausted) {
        if (exhausted) outOfCredit(old);
        if (settling) {
            cut = limit;
            settling = false;
        }
    }

    boolean ready(long horizon) {
        if (limited != 2 || validating || paused || undo) return false;
        double recent = last();
        return window * 1e9 > recent * horizon * 17 / 16 && 2 * recent > best();
    }

    /** Fold later releases into the window until it reaches its pre-trial size.
     * The credit already earned at the first update remains available throughout. */
    long revert(long released, long current) {
        if (!undo) return current;
        if (floor == 0) floor = released + current;
        // Memory pressure may have taken the window below that size already.
        long w = current <= from ? current : Num.clamp(floor - released, from, current);
        if (w <= from) {
            undo = false;
            floor = 0;
        }
        return w;
    }

    /** Exclude the burst that fills the first advertisement carrying the larger window. */
    void grew(long old, long w, boolean isTrial) {
        if (isTrial && !validating && !undo) from = old;
        floor = 0;
        validating = isTrial;
        window = w;
        settling = true;
        open = undo = false;
        limited = 0;
    }

    /** Preserve the credit boundary and any rollback owed for an interrupted trial. */
    void reset() {
        undo |= validating;
        validating = paused = open = blocked = false;
        window = at = bytes = tried = 0;
        idle = 0;
        plain = 0;
        limited = next = 0;
        Arrays.fill(rates, 0);
    }
}
