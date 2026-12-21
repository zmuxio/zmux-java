package io.zmux.control;

import io.zmux.Direction;
import io.zmux.MemberId;
import io.zmux.PipeId;

/** An observation suitable for the evidence of a replacement intent. */
public record QualityReference(SessionTarget.QualityInput.Field field, long identity,
                               PipeId attachment, long at, long validUntil, long timingGeneration) {
    /** Provenance of the field in the receive direction. */
    public enum Source { LOCAL, PEER }

    public Source source() {
        return switch (field) {
            case DELIVERY, LOAD, LOSS -> Source.PEER;
            default -> Source.LOCAL;
        };
    }

    /** Binds the receive observation to the pool view and member from which it was obtained. */
    public SessionTarget.QualityInput replacementInput(long binding, long targetRevision, MemberId member) {
        return new SessionTarget.QualityInput(binding, targetRevision, member, attachment, Direction.INBOUND,
                attachment.value(), field, identity, at, validUntil, null, timingGeneration);
    }
}
