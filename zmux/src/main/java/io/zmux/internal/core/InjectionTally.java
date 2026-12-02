package io.zmux.internal.core;

import io.zmux.shaping.InjectionStats;
import io.zmux.shaping.RuntimeReason;
import java.util.EnumMap;

/** Adjudication counts owned by the session loop. */
public final class InjectionTally {
    private final EnumMap<RuntimeReason, Long> counts = new EnumMap<>(RuntimeReason.class);
    private long accepted;

    public void record(RuntimeReason reason) {
        if (reason == null) {
            accepted = WireMeter.addSat(accepted, 1);
        } else {
            switch (reason) {
                case TARGET_MET, DISABLED, RATE_LIMIT, CLIPPED_ROOM, INSUFFICIENT_COVER_CREDIT, OVERHEAD_LIMIT ->
                        counts.merge(reason, 1L, WireMeter::addSat);
                default -> { }
            }
        }
    }

    private long count(RuntimeReason reason) { return counts.getOrDefault(reason, 0L); }

    public InjectionStats snapshot() {
        return new InjectionStats(accepted, count(RuntimeReason.TARGET_MET), count(RuntimeReason.DISABLED),
                count(RuntimeReason.RATE_LIMIT), count(RuntimeReason.CLIPPED_ROOM),
                count(RuntimeReason.INSUFFICIENT_COVER_CREDIT), count(RuntimeReason.OVERHEAD_LIMIT));
    }
}
