package io.zmux.control;

/** Why a quota's anchor was unavailable when the quota failed over, named as the controller's blocking reasons. */
public enum AffinityBlocker {
    /** Ordinary cooldown of the anchor or, for an ordinary start, a degradation of a needed direction. */
    COOLING,
    /** The peer's authenticated retry time. */
    PEER_RETRY,
    /** A protocol Join refusal backoff. */
    REFUSAL_BACKOFF,
    /** A topology exclusion or withdrawn authorization in the session policy. */
    UNAUTHORIZED,
    /** The anchor left the quota or its layout no longer covers the quota's directions. */
    COVERAGE;

    /** The stable name ({@code cooling}, {@code peer_retry}, ...). */
    public String reason() { return name().toLowerCase(java.util.Locale.ROOT); }

    static AffinityBlocker of(CarrierCache.Suppression reason) {
        return switch (reason) {
            case COOLING -> COOLING;
            case PEER_RETRY -> PEER_RETRY;
            case REFUSAL_BACKOFF -> REFUSAL_BACKOFF;
            case UNAUTHORIZED -> UNAUTHORIZED;
            default -> COVERAGE;
        };
    }
}
