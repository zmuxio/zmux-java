package io.zmux.internal.core;

/** Send-order segments (start, end, position). */
final class LongTriples extends LongRing {
    LongTriples() { super(3); }

    long a(int i) { return values[offset(i)]; }
    long b(int i) { return values[offset(i) + 1]; }
    long c(int i) { return values[offset(i) + 2]; }

    void setB(int i, long x) { values[offset(i) + 1] = x; }

    void add(long a, long b, long c) {
        int at = append();
        values[at] = a;
        values[at + 1] = b;
        values[at + 2] = c;
    }
}
