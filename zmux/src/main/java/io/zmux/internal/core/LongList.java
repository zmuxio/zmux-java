package io.zmux.internal.core;

/** Send positions in FIFO order. */
final class LongList extends LongRing {
    LongList() { super(1); }

    long get(int i) { return values[offset(i)]; }

    void add(long v) {
        int at = append();
        values[at] = v;
    }

    /** Keeps the earliest entries and coalesces excess progress into the newest mark. */
    void addBounded(long v, int limit) {
        if (size() < limit) add(v);
        else values[offset(size() - 1)] = v;
    }

    void shortenFrom(long end, int removed) {
        for (int i = size() - 1; i >= 0 && get(i) >= end; i--) values[offset(i)] -= removed;
    }
}
