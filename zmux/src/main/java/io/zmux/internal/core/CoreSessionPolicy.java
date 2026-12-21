package io.zmux.internal.core;

import io.zmux.CapacityLimits;
import java.util.Objects;

/** The immutable facts the protocol owner needs to commit session policy. */
public record CoreSessionPolicy(long revision, CapacityLimits limits,
                                java.util.Map<String, io.zmux.Directions> topology, long stabilityHold) {
    public static final long DEFAULT_STABILITY_HOLD = 5 * Time.SECOND;
    public static final CoreSessionPolicy DEFAULT = new CoreSessionPolicy(CapacityLimits.defaults());

    public CoreSessionPolicy {
        Objects.requireNonNull(limits, "limits");
        topology = java.util.Map.copyOf(topology);
    }

    public CoreSessionPolicy(long revision, CapacityLimits limits,
                             java.util.Map<String, io.zmux.Directions> topology) {
        this(revision, limits, topology, DEFAULT_STABILITY_HOLD);
    }

    public CoreSessionPolicy(long revision, CapacityLimits limits) {
        this(revision, limits, java.util.Map.of());
    }

    public CoreSessionPolicy(CapacityLimits limits) { this(0, limits, java.util.Map.of()); }

    public static int carrierLimit(CapacityLimits limits, int envelope) {
        return limits.localCarriers() == 0 ? Math.multiplyExact(2, envelope) : limits.localCarriers();
    }

    public boolean allows(String candidate, int mask) {
        var allowed = topology.get(candidate);
        return allowed == null || (((mask & Action.DIR_IN) == 0 || allowed.receives())
                && ((mask & Action.DIR_OUT) == 0 || allowed.sends()));
    }
}
