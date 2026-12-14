package io.zmux.internal.core;

/** A fixed-memory byte budget for optional copies of reliable and unreliable data. */
final class CopyBudget {
    private static final int WINDOW = 10;
    private static final int BUCKETS = WINDOW + 1;
    private long[] seconds;
    private long[] originals;
    private long[] copies;
    private final int percent;
    private final long origin;
    private long burst = -1;

    CopyBudget(int percent, long origin) {
        this.percent = percent;
        this.origin = origin;
    }

    void negotiateBurst(long bytes) {
        if (burst < 0) burst = bytes;
    }

    boolean enabled() { return percent != 0; }

    private long second(long now) { return Time.sub(now, origin) / Time.SECOND; }

    private int bucket(long now) {
        if (seconds == null) {
            seconds = new long[BUCKETS];
            java.util.Arrays.fill(seconds, -1);
            originals = new long[BUCKETS];
            copies = new long[BUCKETS];
        }
        long second = second(now);
        int index = (int) (second % BUCKETS);
        if (seconds[index] != second) {
            seconds[index] = second;
            originals[index] = copies[index] = 0;
        }
        return index;
    }

    void original(long now, long bytes) {
        int index = bucket(now);
        originals[index] = Time.add(originals[index], bytes);
    }

    /** Extra payload charged in every bin whose end is after the window start, current bin included. */
    long charged(long now) { return sum(now, copies, WINDOW + 1); }

    /** Original payload in the bins that start after the window start, current bin included. */
    long originals(long now) { return sum(now, originals, WINDOW); }

    private long sum(long now, long[] bins, int ages) {
        if (bins == null) return 0;
        long second = second(now), total = 0;
        for (int i = 0; i < BUCKETS; i++) {
            if (seconds[i] >= 0 && second - seconds[i] < ages) total = Time.add(total, bins[i]);
        }
        return total;
    }

    long remaining(long now) {
        if (!enabled()) return 0;
        long original = originals(now);
        long allowance = original / 100 * percent + original % 100 * percent / 100;
        return Math.max(0, Time.add(allowance - charged(now), Math.max(0, burst)));
    }

    void copy(long now, long bytes) {
        int index = bucket(now);
        copies[index] = Time.add(copies[index], bytes);
    }
}
