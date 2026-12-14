package io.zmux.shaping;

import io.zmux.internal.util.Num;
import io.zmux.internal.wire.TransportParams;

/** Worst recovery over the reachable rate/burst pairs before preamble negotiation. */
public record GateRequirement(long waitMicros, long slowestRate) {
    public static final GateRequirement NONE = new GateRequirement(0, 0);

    public GateRequirement {
        if (waitMicros < 0 || slowestRate < 0 || slowestRate > Account.MAX_RATE) {
            throw new IllegalArgumentException("invalid gate requirement");
        }
    }

    public static long waitMicros(long rate, long burst, long minTokens) {
        if (rate == 0) return 0;
        // The recovery quantum has a 64-byte floor even when the burst is smaller: the upper bound is raised to the
        // floor so the bounds stay ordered.
        long quantum = Num.clamp(rate / 1000, 64, Math.max(64, burst));
        long need = Math.max(0, Math.subtractExact(quantum, minTokens));
        return Math.ceilDiv(Math.multiplyExact(need, 1_000_000), rate);
    }

    public GateRequirement combine(GateRequirement other) {
        long slow = slowestRate == 0 || other.slowestRate == 0 ? Math.max(slowestRate, other.slowestRate)
                : Math.min(slowestRate, other.slowestRate);
        return new GateRequirement(Math.max(waitMicros, other.waitMicros), slow);
    }

    private long requiredWait(int preamble) {
        return slowestRate == 0 ? waitMicros : Math.max(waitMicros, Math.ceilDiv(preamble * 1_000_000L, slowestRate));
    }

    /** The bundle admission certificate, valid for any negotiated preamble. */
    public GateRequirement withMaxPreamble() {
        return new GateRequirement(requiredWait(TransportParams.MAX_PREAMBLE_SIZE), slowestRate);
    }

    public boolean fits(long delayMicros, int preamble) {
        return requiredWait(preamble) <= delayMicros;
    }
}
