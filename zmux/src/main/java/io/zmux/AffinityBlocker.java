package io.zmux;

/** Why a quota's anchor was unavailable when the quota failed over. */
public enum AffinityBlocker {
    /** Ordinary cooldown of the anchor. */
    ORDINARY_COOLING,
    /** An authenticated peer retry time or protocol refusal backoff. */
    RETRY_AFTER,
    /** A topology exclusion or withdrawn authorization in the session policy. */
    EXCLUDED,
    /** The anchor left the quota or its layout no longer covers the quota's directions. */
    COVERAGE;

    static AffinityBlocker of(CarrierCache.Suppression reason) {
        return switch (reason) {
            case COOLING -> ORDINARY_COOLING;
            case RETRY_AFTER -> RETRY_AFTER;
            case UNAUTHORIZED -> EXCLUDED;
            default -> COVERAGE;
        };
    }
}
