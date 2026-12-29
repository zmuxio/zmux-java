package io.zmux.http;

import io.zmux.internal.exchange.ExchangeAccess;

/** One delivery window per direction. Only the fastest request of each round contributes to the peak. */
final class PieceSizing {
    private static final int HISTORY = ExchangeAccess.RATE_ROUNDS + 1;
    private final long[] at = new long[HISTORY], times = new long[HISTORY], spread = new long[HISTORY];
    private final int[] sizes = new int[HISTORY];
    private int round, target, largestWrite;
    private long roundEnd, baseAt, base;
    private int before;
    private long turnaround, changed;

    void offered(int bytes) { largestWrite = Math.max(largestWrite, bytes); }

    int size(int limit, long now) {
        return target == 0 || now - at[round] > ExchangeAccess.RATE_WINDOW ? limit : target;
    }

    void delivered(int n, int slots, int limit, long sent, long now) {
        long t = now - sent;
        if (n == 0 || t <= 0) return;
        if (base == 0 || t <= base || now - baseAt > ExchangeAccess.MIN_RTT_WINDOW) {
            base = t;
            baseAt = now;
        }
        if (n != size(limit, now)) return;
        boolean cold = target == 0 || now - at[round] > ExchangeAccess.RATE_WINDOW;
        if (cold) before = 0;
        if (cold || sent - roundEnd >= 0) {
            roundEnd = now;
            round = (round + 1) % HISTORY;
            times[round] = spread[round] = 0;
        }
        double peak = (double) n / t;
        if (times[round] == 0 || peak >= (double) sizes[round] / times[round]) {
            at[round] = now;
            times[round] = t;
            sizes[round] = n;
        }
        long jitter = 0, fast = t, slow = t;
        for (int i = 0; i < HISTORY; i++) {
            if (times[i] == 0 || now - at[i] > ExchangeAccess.RATE_WINDOW) continue;
            peak = Math.max(peak, (double) sizes[i] / times[i]);
            jitter = Math.max(jitter, spread[i]);
            if (sizes[i] == n) {
                fast = Math.min(fast, times[i]);
                slow = Math.max(slow, times[i]);
            }
        }
        // Compare two full sizes after the older flight drains. The intercept
        // of t = d + n/r distinguishes a longer route from slower serialization.
        if (before > n) {
            if (changed == 0) changed = now;
            else if (sent - changed >= 0) {
                long d = fast - (long) ((double) (turnaround - fast) * n / (before - n));
                if (d > base) {
                    base = Math.min(fast, d);
                    baseAt = now;
                }
                before = 0;
            }
        }
        // Only a faster response confirms that the previous delay was transient.
        if (slow > t) {
            spread[round] = slow - t;
            jitter = Math.max(jitter, slow - t);
        }
        double gain = slots == 1 ? 10 : (double) slots / (slots - 1);
        int floor = slots == 1 ? Math.max(32 << 10, 2 * Math.min(64 << 10, largestWrite))
                : Math.ceilDiv(largestWrite, slots);
        target = Math.clamp((long) Math.ceil(peak * (base + jitter) * gain), Math.min(floor, limit), limit);
        if (slots > 1 && target > n && jitter == 0) target = Math.clamp(2L * n, target, limit);
        if (target != n) changed = 0;
        if (target < n && before == 0 && !cold) {
            before = n;
            turnaround = slow;
        }
    }
}
