package io.zmux;

/**
 * Local attachment, carrier and peer Join limits.
 *
 * @param steadyAttachments the steady limit for locally initiated attachments
 * @param joinHeadroom temporary attachment capacity, null for the default
 * @param localCarriers the maximum carrier leases, including carriers awaiting I/O release
 * @param pendingPeerJoins the independent limit for each of authorization execution and unconfirmed peer Joins
 */
public record CapacityLimits(int steadyAttachments, Integer joinHeadroom, int localCarriers, int pendingPeerJoins) {
    public static final int DEFAULT_JOIN_HEADROOM = 8;
    public static final int DEFAULT_PENDING_PEER_JOINS = 4;

    private static final CapacityLimits DEFAULT = new CapacityLimits(1, null, 0, 0);

    public CapacityLimits {
        if (steadyAttachments == 0) steadyAttachments = 1;
        if (joinHeadroom == null) joinHeadroom = DEFAULT_JOIN_HEADROOM;
        long envelope = (long) steadyAttachments + joinHeadroom;
        if (steadyAttachments < 1 || joinHeadroom < 0 || envelope > Integer.MAX_VALUE / 2
                || localCarriers < 0 || pendingPeerJoins < 0) {
            throw new IllegalArgumentException("invalid session capacity limits");
        }
        if (localCarriers == 0) localCarriers = (int) (2 * envelope);
        if (pendingPeerJoins == 0) pendingPeerJoins = DEFAULT_PENDING_PEER_JOINS;
    }

    public static CapacityLimits defaults() { return DEFAULT; }

    /**
     * These limits with the given steady attachment limit. A carrier limit still at its derived value (twice the
     * attachment envelope) follows the new envelope.
     */
    public CapacityLimits withSteadyAttachments(int steadyAttachments) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, derivedCarriers() ? 0 : localCarriers, pendingPeerJoins);
    }

    /** These limits with the given Join headroom; a derived carrier limit follows, as for the steady limit. */
    public CapacityLimits withJoinHeadroom(int joinHeadroom) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, derivedCarriers() ? 0 : localCarriers, pendingPeerJoins);
    }

    /** These limits with the given carrier lease limit; zero derives it from the attachment envelope. */
    public CapacityLimits withLocalCarriers(int localCarriers) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, localCarriers, pendingPeerJoins);
    }

    /** These limits with the given pending peer Join limit; zero selects the default. */
    public CapacityLimits withPendingPeerJoins(int pendingPeerJoins) {
        return new CapacityLimits(steadyAttachments, joinHeadroom, localCarriers, pendingPeerJoins);
    }

    private boolean derivedCarriers() { return localCarriers == 2L * attachmentLimit(); }

    /** Total local attachment capacity, including temporary Join headroom. */
    public int attachmentLimit() { return steadyAttachments + joinHeadroom; }
}
