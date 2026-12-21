package io.zmux;

/**
 * Local attachment, carrier and peer Join limits.
 */
public final class CapacityLimits {
    private final int steadyAttachments;
    private final int joinHeadroom;
    private final int carrierLimit;
    private final int pendingPeerJoins;

    public static final int DEFAULT_JOIN_HEADROOM = 8;
    public static final int DEFAULT_PENDING_PEER_JOINS = 4;

    private static final CapacityLimits DEFAULT = new CapacityLimits(1, CapacityLimits.DEFAULT_JOIN_HEADROOM, 0, 0);

    public static Builder builder() { return new Builder(); }

    /** Builds immutable session capacity limits. */
    public static final class Builder {
        private int steady = DEFAULT.steadyAttachments;
        private int headroom = DEFAULT.joinHeadroom;
        private int carriers;
        private int pending = DEFAULT.pendingPeerJoins;

        private Builder() {}
        public Builder steadyAttachments(int value) { steady = value; return this; }
        public Builder joinHeadroom(int value) { headroom = value; return this; }
        /** Zero uses twice the initial session envelope. An explicit positive value stays fixed. */
        public Builder localCarriers(int value) { carriers = value; return this; }
        public Builder pendingPeerJoins(int value) { pending = value; return this; }
        public CapacityLimits build() { return new CapacityLimits(steady, headroom, carriers, pending); }
    }

    Builder toBuilder() {
        return builder().steadyAttachments(steadyAttachments).joinHeadroom(joinHeadroom)
                .localCarriers(carrierLimit).pendingPeerJoins(pendingPeerJoins);
    }

    private CapacityLimits(int steadyAttachments, int joinHeadroom, int carrierLimit, int pendingPeerJoins) {
        if (steadyAttachments == 0) steadyAttachments = 1;
        long envelope = (long) steadyAttachments + joinHeadroom;
        check("steadyAttachments", steadyAttachments, Integer.MAX_VALUE - Math.max(0, joinHeadroom));
        check("joinHeadroom", joinHeadroom, Integer.MAX_VALUE - steadyAttachments);
        check("localCarriers", carrierLimit, Integer.MAX_VALUE);
        check("pendingPeerJoins", pendingPeerJoins, Integer.MAX_VALUE);
        if (carrierLimit == 0 && envelope > Integer.MAX_VALUE / 2) {
            throw new IllegalArgumentException("multipath.localCarriers=0 requires steadyAttachments + joinHeadroom <= "
                    + Integer.MAX_VALUE / 2 + ", got " + envelope + ". Set a positive localCarriers limit.");
        }
        this.steadyAttachments = steadyAttachments;
        this.joinHeadroom = joinHeadroom;
        this.carrierLimit = carrierLimit;
        this.pendingPeerJoins = pendingPeerJoins == 0 ? DEFAULT_PENDING_PEER_JOINS : pendingPeerJoins;
    }

    private static void check(String field, int value, int max) {
        if (value < 0 || value > max) throw new IllegalArgumentException("multipath." + field + "=" + value
                + " is outside 0.." + max + ". Choose a value in that range.");
    }

    public int steadyAttachments() { return steadyAttachments; }
    public int joinHeadroom() { return joinHeadroom; }
    public int pendingPeerJoins() { return pendingPeerJoins; }

    @Override public boolean equals(Object other) {
        return other instanceof CapacityLimits that && steadyAttachments == that.steadyAttachments
                && joinHeadroom == that.joinHeadroom && carrierLimit == that.carrierLimit
                && pendingPeerJoins == that.pendingPeerJoins;
    }

    @Override public int hashCode() {
        return java.util.Objects.hash(steadyAttachments, joinHeadroom, carrierLimit, pendingPeerJoins);
    }

    @Override public String toString() {
        return "CapacityLimits[steadyAttachments=" + steadyAttachments + ", joinHeadroom=" + joinHeadroom
                + ", localCarriers=" + carrierLimit + (carrierLimit == 0 ? " (auto)" : "")
                + ", pendingPeerJoins=" + pendingPeerJoins + "]";
    }

    public static CapacityLimits defaults() { return DEFAULT; }

    /**
     * These limits with the given steady attachment limit. Automatic limits use the initial session envelope.
     */
    public CapacityLimits withSteadyAttachments(int steadyAttachments) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, carrierLimit, pendingPeerJoins);
    }

    /** These limits with the given Join headroom. */
    public CapacityLimits withJoinHeadroom(int joinHeadroom) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, carrierLimit, pendingPeerJoins);
    }

    /** These limits with the given carrier lease limit; zero derives it from the attachment envelope. */
    public CapacityLimits withLocalCarriers(int localCarriers) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, localCarriers, pendingPeerJoins);
    }

    /** These limits with the given pending peer Join limit; zero selects the default. */
    public CapacityLimits withPendingPeerJoins(int pendingPeerJoins) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, carrierLimit, pendingPeerJoins);
    }

    /** Configured carrier limit, or zero for twice the initial session envelope. */
    public int localCarriers() { return carrierLimit; }

    /** Total local attachment capacity, including temporary Join headroom. */
    public int attachmentLimit() { return steadyAttachments + joinHeadroom; }
}
