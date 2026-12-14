package io.zmux.internal.core;

import io.zmux.shaping.CoverIntent;
import io.zmux.shaping.RuntimeReason;
import java.util.function.IntUnaryOperator;

/** Final placement and byte admission for a validated, due cover request. */
public record CoverAdmission(int bytes, int cost, RuntimeReason reason) {
    private CoverAdmission(RuntimeReason reason) { this(0, 0, reason); }

    public static CoverAdmission decide(CoverIntent request, int capacity, int quantum, IntUnaryOperator cost,
                                        long measured, long pending, long candidate, long room,
                                        java.util.function.LongFunction<RuntimeReason> shortfall,
                                        boolean disabled, boolean rateLimited) {
        if (request.target() && Long.compareUnsigned(measured, request.amount()) >= 0) {
            return new CoverAdmission(RuntimeReason.TARGET_MET);
        }
        if (disabled) return new CoverAdmission(RuntimeReason.DISABLED);
        if (rateLimited) return new CoverAdmission(RuntimeReason.RATE_LIMIT);

        int bytes;
        if (request.target()) {
            long used = BalanceMeter.addSat(BalanceMeter.addSat(measured, pending), candidate);
            long gap = Long.compareUnsigned(used, request.amount()) >= 0 ? 0 : request.amount() - used;
            bytes = within(capacity, quantum, gap, cost);
            if (bytes == 0) return new CoverAdmission(RuntimeReason.CLIPPED_ROOM);
            bytes = within(bytes, quantum, room, cost);
            if (bytes == 0) return new CoverAdmission(why(shortfall, cost.applyAsInt(quantum)));
        } else {
            bytes = (int) Math.min(capacity, request.amount()) / quantum * quantum;
            if (bytes <= 0) return new CoverAdmission(RuntimeReason.CLIPPED_ROOM);
            if (cost.applyAsInt(bytes) > room) return new CoverAdmission(why(shortfall, cost.applyAsInt(bytes)));
        }
        return new CoverAdmission(bytes, cost.applyAsInt(bytes), null);
    }

    /** The reason the charge gives for not paying want: the kind of the account that ends its first short chain. */
    private static RuntimeReason why(java.util.function.LongFunction<RuntimeReason> shortfall, long want) {
        RuntimeReason reason = shortfall.apply(want);
        return reason == null ? RuntimeReason.OVERHEAD_LIMIT : reason;
    }

    private static int within(int maximum, int quantum, long room, IntUnaryOperator cost) {
        int low = 0, high = maximum / quantum;
        while (low < high) {
            int mid = high - (high - low) / 2;
            if (cost.applyAsInt(mid * quantum) <= room) low = mid;
            else high = mid - 1;
        }
        return low * quantum;
    }
}
