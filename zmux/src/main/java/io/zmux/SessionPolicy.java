package io.zmux;

import java.time.Duration;
import java.util.Objects;

/**
 * Versioned session policy installed on the protocol owner. Versions are unsigned 64-bit values.
 * A null authorizer permits authenticated Joins subject to the session's record policy.
 */
public record SessionPolicy(long revision, AuthorizeJoin authorizeJoin, CapacityLimits limits,
                            java.util.Map<String, Directions> topology, Duration stabilityHold, boolean revokeJoinAuthorization) {
    private static final SessionPolicy DEFAULT = new SessionPolicy(0, null, CapacityLimits.defaults(), java.util.Map.of(),
            Duration.ofNanos(io.zmux.internal.core.CoreSessionPolicy.DEFAULT_STABILITY_HOLD), false);

    public SessionPolicy {
        Objects.requireNonNull(limits, "limits");
        Objects.requireNonNull(stabilityHold, "stabilityHold");
        if (stabilityHold.isNegative() || io.zmux.internal.core.Time.nanos(stabilityHold) == Long.MAX_VALUE) {
            throw new IllegalArgumentException("invalid stability hold");
        }
        topology = java.util.Map.copyOf(topology);
        if (topology.containsKey("")) throw new IllegalArgumentException("empty candidate ID");
    }

    public static SessionPolicy defaults() { return DEFAULT; }

    /** This policy at the given revision. */
    public SessionPolicy withRevision(long revision) { return new SessionPolicy(revision, authorizeJoin, limits, topology, stabilityHold, revokeJoinAuthorization); }

    /** Requests revocation of earlier Join authorizations when the session commits this policy. */
    public SessionPolicy withRevokeJoinAuthorization(boolean revoke) {
        return new SessionPolicy(revision, authorizeJoin, limits, topology, stabilityHold, revoke);
    }

    /** This policy with the given Join authorizer; null permits authenticated Joins. */
    public SessionPolicy withAuthorizeJoin(AuthorizeJoin authorizeJoin) {
        return new SessionPolicy(revision, authorizeJoin, limits, topology, stabilityHold, revokeJoinAuthorization);
    }

    /** This policy with the given capacity limits. */
    public SessionPolicy withLimits(CapacityLimits limits) { return new SessionPolicy(revision, authorizeJoin, limits, topology, stabilityHold, revokeJoinAuthorization); }

    /** This policy with the given directional topology by candidate ID. */
    public SessionPolicy withTopology(java.util.Map<String, Directions> topology) {
        return new SessionPolicy(revision, authorizeJoin, limits, topology, stabilityHold, revokeJoinAuthorization);
    }

    /** This policy with the given stability hold. */
    public SessionPolicy withStabilityHold(Duration hold) {
        return new SessionPolicy(revision, authorizeJoin, limits, topology, hold, revokeJoinAuthorization);
    }

    io.zmux.internal.core.CoreSessionPolicy core() {
        return new io.zmux.internal.core.CoreSessionPolicy(revision, limits, topology,
                io.zmux.internal.core.Time.nanos(stabilityHold));
    }
}
