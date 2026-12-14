package io.zmux.internal.memory;

import io.zmux.SessionMemory;
import java.math.BigInteger;

/** Maintained under the budget lock. Local deltas update the aggregate in the same cut. */
final class Attribution {
    enum Field {
        CREDIT(0), METADATA(1), WORKSPACE(2), LOANS(3), ACTIVE(4), CARRIER(5), CARRIER_RESERVE(6), FOREIGN(7), CONTINUING(8), NATIVE(9), RELEASABLE(10), WIDE_REFUND(11),
        LEASE(12), PREAMBLE(13), PREAMBLE_FLIGHT(14), FLIGHT(15), SEND(16), RECEIVE(17), OUTSTANDING(18), GAP(19),
        PACKET_SEND(20), PACKET_RECEIVE(21), ENTRIES(22), PACKET_BACKING(23), DESCRIPTORS(24), CAPACITY(25), CAPSULE(26);

        private final int index;
        Field(int index) { this.index = index; }
    }

    // Extend the same account on its first packet charge. Snapshot reads never grow it.
    private static final int FIELD_COUNT = Field.values().length;
    private long[] values = new long[Field.PACKET_SEND.index];
    private BigInteger[] overflow;
    private final Attribution aggregate;

    Attribution(Attribution aggregate) { this.aggregate = aggregate; }
    long get(Field f) { return f.index < values.length ? values[f.index] : 0; }

    private void ensure(Field f) {
        if (f.index >= values.length) values = java.util.Arrays.copyOf(values, FIELD_COUNT);
    }

    // The aggregate already owns physical leases from before attachment.
    void local(Field f, long delta) {
        if (delta == 0) return;
        ensure(f);
        values[f.index] += delta;
    }

    void set(Field f, long value) {
        long delta = value - get(f);
        if (delta != 0) add(f, delta);
    }

    void add(Field f, long delta) {
        if (delta == 0) return;
        ensure(f);
        int i = f.index;
        if ((overflow != null && overflow[i] != null) || delta > Long.MAX_VALUE - values[i]) {
            addWide(f, BigInteger.valueOf(delta));
            return;
        }
        values[i] += delta;
        if (aggregate != null) aggregate.add(f, delta);
    }

    void addWide(Field f, BigInteger delta) {
        ensure(f);
        int i = f.index;
        if (overflow == null) overflow = new BigInteger[FIELD_COUNT];
        var amount = (overflow[i] == null ? BigInteger.valueOf(values[i]) : overflow[i]).add(delta);
        overflow[i] = amount.bitLength() > 63 ? amount : null;
        values[i] = overflow[i] == null ? amount.longValue() : Long.MAX_VALUE;
        if (aggregate != null) aggregate.addWide(f, delta);
    }

    long refundable() {
        long wide = get(Field.WIDE_REFUND);
        return wide + Math.min(Long.MAX_VALUE - wide, get(Field.RELEASABLE));
    }

    SessionMemory snapshot(long generation, long committed, boolean wide) {
        long carrier = get(Field.CARRIER);
        long workspace = get(Field.WORKSPACE) + get(Field.CARRIER_RESERVE);
        long metadata = get(Field.METADATA);
        long credit = get(Field.CREDIT);
        long live = Math.max(0, Math.max(0, committed - metadata) - workspace - credit);
        long flight = get(Field.FLIGHT), pre = get(Field.PREAMBLE_FLIGHT);
        return new SessionMemory(generation, committed, wide, refundable(), live, credit, metadata,
                workspace, committed - carrier, carrier, get(Field.LOANS), get(Field.ACTIVE), get(Field.GAP),
                get(Field.LEASE), get(Field.PREAMBLE), pre, flight, get(Field.SEND), Math.max(0, flight - pre),
                get(Field.RECEIVE), get(Field.OUTSTANDING), get(Field.PACKET_SEND), get(Field.PACKET_RECEIVE),
                get(Field.ENTRIES), get(Field.PACKET_BACKING) + get(Field.NATIVE), get(Field.DESCRIPTORS), get(Field.CAPACITY), get(Field.CAPSULE), carrier - get(Field.CARRIER_RESERVE), get(Field.FOREIGN));
    }
}
