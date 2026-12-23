package io.zmux;

import io.zmux.control.SessionTarget;

import java.util.List;

/** A session owner's view of direction coverage, members and occupied capacity. */
public record CapacitySnapshot(long observed, long policyRevision, long authGeneration, long epoch, Directions required, Directions covered,
                               Directions stable, List<Member> members, int envelope, int localAttachments, int peerAttachments,
                               int reserved, int pendingPeerJoins, int localCarriers, int authorizationExecutions,
                               CapacityLimits limits, java.util.Map<String, Directions> topology) {
    public CapacitySnapshot {
        members = List.copyOf(members);
        topology = java.util.Map.copyOf(topology);
    }

    /** Effective carrier lease limit, with automatic limits based on the initial envelope. */
    public int effectiveCarrierLimit() {
        return io.zmux.internal.core.CoreSessionPolicy.carrierLimit(limits, envelope);
    }

    /** Number of held attachments, including those still reporting healthy probes. */
    public long heldAttachments() {
        return members.stream().mapToLong(Member::heldAttachments).sum();
    }

    /** An attachment's health, current outbound measurements, and their sample identities. */
    public record Path(PipeId pipe, boolean held, PipeHealth health, java.util.Optional<PathQuality> outbound,
                       java.util.Optional<ObservedLoss> outboundLoss, List<QualitySample> samples,
                       java.util.Optional<PeerReceiveQuality> inbound) {
        public Path { samples = List.copyOf(samples); }
    }

    /** Identity and original expiry of a still-valid observation from this path. */
    public record QualitySample(SessionTarget.QualityInput.Field field, long identity, long sampledAt, long validUntil,
                                CarrierId connection, long counterGeneration) {}

    /** The shared native interval and its observation and expiry in the session clock domain. */
    public record ObservedLoss(CarrierLoss interval, long sampledAt, long validUntil) {}

    /**
     * An attachment group and its current contribution to coverage. {@code candidate} is empty for a member of the host;
     * {@code kept} marks an attributed one that its controller counts but never drains by itself.
     */
    public record Member(MemberId id, String candidate, boolean kept, List<PipeId> pipes, Directions expected, Directions covered,
                         Directions stable, boolean complete, boolean draining, long joinedAt, boolean rotationDue, List<Path> paths) {
        public Member { pipes = List.copyOf(pipes); paths = List.copyOf(paths); }

        /** The held attachments in this member. Each direction of a pair belongs to the same attachment. */
        public long heldAttachments() { return paths.stream().filter(Path::held).count(); }
    }
}
