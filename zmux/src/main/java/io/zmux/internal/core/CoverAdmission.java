package io.zmux.internal.core;

import io.zmux.shaping.CoverIntent;
import io.zmux.shaping.RuntimeReason;
import java.util.function.IntUnaryOperator;

/** Final placement and byte admission for a validated, due cover request. */
public record CoverAdmission(int bytes, int cost, RuntimeReason reason) {
    private CoverAdmission(RuntimeReason reason) { this(0, 0, reason); }

    public static CoverAdmission decide(CoverIntent request, int capacity, int quantum, IntUnaryOperator cost,
                                        long measured, long pending, long candidate, long credit, long room,
                                        boolean disabled, boolean rateLimited) {
        if (request.target() && Long.compareUnsigned(measured, request.amount()) >= 0) {
            return new CoverAdmission(RuntimeReason.TARGET_MET);
        }
        if (disabled) return new CoverAdmission(RuntimeReason.DISABLED);
        if (rateLimited) return new CoverAdmission(RuntimeReason.RATE_LIMIT);

        int bytes;
        if (request.target()) {
            long used = WireMeter.addSat(WireMeter.addSat(measured, pending), candidate);
            long gap = Long.compareUnsigned(used, request.amount()) >= 0 ? 0 : request.amount() - used;
            bytes = within(capacity, quantum, gap, cost);
            if (bytes == 0) return new CoverAdmission(RuntimeReason.CLIPPED_ROOM);
            bytes = within(bytes, quantum, credit, cost);
            if (bytes == 0) return new CoverAdmission(RuntimeReason.INSUFFICIENT_COVER_CREDIT);
            bytes = within(bytes, quantum, room, cost);
            if (bytes == 0) return new CoverAdmission(RuntimeReason.OVERHEAD_LIMIT);
        } else {
            bytes = (int) Math.min(capacity, request.amount()) / quantum * quantum;
            if (bytes <= 0) return new CoverAdmission(RuntimeReason.CLIPPED_ROOM);
            if (cost.applyAsInt(bytes) > credit) return new CoverAdmission(RuntimeReason.INSUFFICIENT_COVER_CREDIT);
            if (cost.applyAsInt(bytes) > room) return new CoverAdmission(RuntimeReason.OVERHEAD_LIMIT);
        }
        return new CoverAdmission(bytes, cost.applyAsInt(bytes), null);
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
