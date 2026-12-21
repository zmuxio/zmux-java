package io.zmux;

import java.time.Duration;
import java.util.Objects;

/**
 * Versioned session policy installed on the protocol owner. Versions are unsigned 64-bit values.
 * A null authorizer permits authenticated Joins subject to the session's record policy.
 *
 * <p>Publish an updated policy through {@link ZmuxSession.Membership#setSessionPolicy}
 * with a strictly greater unsigned revision. A new authorizer applies to subsequent joins.
 * Use {@link #withRevokeJoinAuthorization} to revoke older decisions as part of the
 * policy commit. An older join still awaiting attachment can then be rejected.
 * A zero local-carrier limit selects twice the initial attachment envelope.
 */
public final class SessionPolicy {
    private final long revision;
    private final AuthorizeJoin authorizeJoin;
    private final CapacityLimits limits;
    private final java.util.Map<String, Directions> topology;
    private final Duration stabilityHold;
    private final boolean revokeJoinAuthorization;

    private SessionPolicy(Builder builder) {
        if (builder.stabilityHold.isNegative()) {
            throw new IllegalArgumentException("multipath.stabilityHold=" + builder.stabilityHold + " must be nonnegative. Use Duration.ZERO for no hold.");
        }
        if (builder.topology.containsKey("")) throw new IllegalArgumentException("multipath.topology contains an empty key. Supply nonempty candidate IDs.");
        revision = builder.revision;
        authorizeJoin = builder.authorizeJoin;
        limits = builder.limits;
        topology = builder.topology;
        stabilityHold = builder.stabilityHold;
        revokeJoinAuthorization = builder.revokeJoinAuthorization;
    }

    public long revision() { return revision; }
    public AuthorizeJoin authorizeJoin() { return authorizeJoin; }
    public CapacityLimits limits() { return limits; }
    public java.util.Map<String, Directions> topology() { return topology; }
    public Duration stabilityHold() { return stabilityHold; }
    public boolean revokeJoinAuthorization() { return revokeJoinAuthorization; }

    @Override public boolean equals(Object other) {
        return other instanceof SessionPolicy that
                && revision == that.revision
                && Objects.equals(authorizeJoin, that.authorizeJoin)
                && Objects.equals(limits, that.limits)
                && Objects.equals(topology, that.topology)
                && Objects.equals(stabilityHold, that.stabilityHold)
                && revokeJoinAuthorization == that.revokeJoinAuthorization;
    }

    @Override public int hashCode() {
        return Objects.hash(revision, authorizeJoin, limits, topology, stabilityHold, revokeJoinAuthorization);
    }

    public static Builder builder() { return new Builder(); }

    /** Builds an immutable {@link SessionPolicy}. */
    public static final class Builder {
        private long revision;
        private AuthorizeJoin authorizeJoin;
        private CapacityLimits limits = CapacityLimits.defaults();
        private java.util.Map<String, Directions> topology = java.util.Map.of();
        private Duration stabilityHold = Duration.ofNanos(io.zmux.internal.core.CoreSessionPolicy.DEFAULT_STABILITY_HOLD);
        private boolean revokeJoinAuthorization;

        private Builder() {}
        public Builder revision(long value) { revision = value; return this; }
        public Builder authorizeJoin(AuthorizeJoin value) { return initialAuthorizer(Objects.requireNonNull(value)); }
        Builder initialAuthorizer(AuthorizeJoin value) { authorizeJoin = value; return this; }
        public Builder limits(CapacityLimits value) { limits = Objects.requireNonNull(value); return this; }
        public Builder topology(java.util.Map<String, Directions> value) { topology = java.util.Map.copyOf(value); return this; }
        public Builder stabilityHold(Duration value) { stabilityHold = Objects.requireNonNull(value); return this; }
        public Builder revokeJoinAuthorization(boolean value) { revokeJoinAuthorization = value; return this; }
        public SessionPolicy build() { return new SessionPolicy(this); }
    }

    private static final SessionPolicy DEFAULT = builder().build();

    public Builder toBuilder() {
        var builder = builder().revision(revision).limits(limits).topology(topology)
                .stabilityHold(stabilityHold).revokeJoinAuthorization(revokeJoinAuthorization);
        builder.authorizeJoin = authorizeJoin;
        return builder;
    }

    /** Removes the policy-specific Join authorizer. */
    public SessionPolicy withoutAuthorizeJoin() {
        var builder = toBuilder();
        builder.authorizeJoin = null;
        return builder.build();
    }

    public static SessionPolicy defaults() { return DEFAULT; }

    /** This policy at the given revision. */
    public SessionPolicy withRevision(long revision) { return toBuilder().revision(revision).build(); }

    /** Requests revocation of earlier Join authorizations when the session commits this policy. */
    public SessionPolicy withRevokeJoinAuthorization(boolean revoke) {
        return toBuilder().revokeJoinAuthorization(revoke).build();
    }

    /** This policy with the given Join authorizer. */
    public SessionPolicy withAuthorizeJoin(AuthorizeJoin authorizeJoin) {
        return toBuilder().authorizeJoin(authorizeJoin).build();
    }

    /** This policy with the given capacity limits. */
    public SessionPolicy withLimits(CapacityLimits limits) { return toBuilder().limits(limits).build(); }

    /** This policy with the given directional topology by candidate ID. */
    public SessionPolicy withTopology(java.util.Map<String, Directions> topology) {
        return toBuilder().topology(topology).build();
    }

    /** This policy with the given stability hold. */
    public SessionPolicy withStabilityHold(Duration hold) {
        return toBuilder().stabilityHold(hold).build();
    }

    io.zmux.internal.core.CoreSessionPolicy core() {
        return new io.zmux.internal.core.CoreSessionPolicy(revision, limits, topology,
                io.zmux.internal.core.Time.nanos(stabilityHold));
    }
}
