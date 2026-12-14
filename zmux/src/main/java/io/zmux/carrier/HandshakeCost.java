package io.zmux.carrier;

import java.util.ArrayList;
import java.util.List;

/** Completed Establish writes transferred together when the session accepts the carrier. */
public record HandshakeCost(List<Unit> units) {
    public static final HandshakeCost ZERO = new HandshakeCost(List.of());

    /**
     * One written message: its dispatch in the System.nanoTime clock domain, its ordinary and optional bytes at the
     * adapter boundary, the charge its optional bytes paid under (null: the default of handshake messages) and its
     * intentional delay. The session admits the optional bytes again, under its own accounts, when it attaches the
     * carrier.
     */
    public record Unit(long dispatchNanoTime, long baselineBytes, int extraBytes, String charge, long addedDelayNanos) {
        public Unit {
            if (baselineBytes < 0 || extraBytes < 0 || addedDelayNanos < 0) throw new IllegalArgumentException("invalid handshake receipt");
        }
    }

    public HandshakeCost { units = List.copyOf(units); }

    public HandshakeCost plus(HandshakeCost other) {
        if (units.isEmpty()) return other;
        if (other.units.isEmpty()) return this;
        var combined = new ArrayList<>(units);
        combined.addAll(other.units);
        return new HandshakeCost(combined);
    }
}
