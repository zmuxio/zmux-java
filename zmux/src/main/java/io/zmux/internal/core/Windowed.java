package io.zmux.internal.core;

import java.util.Arrays;

/** Minimum or maximum over a sliding time span (monotonic deque). */
final class Windowed {
    private final boolean max;
    // A single surviving observation is common for idle and standby pipes.
    // Promote to arrays once, only when the monotonic deque needs a second slot.
    private long firstAt;
    private double firstValue;
    private long[] at;
    private double[] v;
    private int n;

    Windowed(boolean max) {
        this.max = max;
    }

    private boolean dominated(double last, double x) {
        return max ? last <= x : last >= x;
    }

    void update(long now, double x, long span) {
        if (at == null) {
            if (n == 0 || dominated(firstValue, x) || Time.sub(now, firstAt) > span) {
                firstAt = now;
                firstValue = x;
                n = 1;
                return;
            }
            at = new long[4];
            v = new double[4];
            at[0] = firstAt;
            v[0] = firstValue;
        }
        while (n > 0 && dominated(v[n - 1], x)) n--;
        if (n == at.length) {
            at = Arrays.copyOf(at, n * 2);
            v = Arrays.copyOf(v, at.length);
        }
        at[n] = now;
        v[n] = x;
        n++;
        if (max) {
            prune(now, span);
        } else {
            int cut = 0;
            while (cut < n - 1 && Time.sub(now, at[cut]) > span) cut++;
            drop(cut);
        }
    }

    private void drop(int cut) {
        if (cut > 0) {
            System.arraycopy(at, cut, at, 0, n - cut);
            System.arraycopy(v, cut, v, 0, n - cut);
            n -= cut;
        }
    }

    void prune(long now, long span) {
        if (at == null) {
            if (n != 0 && Time.sub(now, firstAt) > span) n = 0;
            return;
        }
        int cut = 0;
        while (cut < n && Time.sub(now, at[cut]) > span) cut++;
        drop(cut);
    }

    boolean has() { return n > 0; }

    double get() { return at == null ? firstValue : v[0]; }
}
