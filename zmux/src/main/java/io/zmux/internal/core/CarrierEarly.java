package io.zmux.internal.core;

/**
 * Where the carrier says received bytes come from (SPEC.md 6.1.2): ordinary input, or carrier early data with or
 * without the carrier's evidence that it accepted the early data and bound it to a plain QMux resumption context.
 */
public enum CarrierEarly {
    /** Ordinary input after the carrier handshake. */
    NONE,
    /** Carrier early data whose context the carrier cannot attribute to plain QMux alone. */
    UNKNOWN_CONTEXT,
    /** Carrier early data accepted and bound to a plain QMux resumption context. */
    PLAIN_QMUX;

    /** Whether the bytes are carrier early data. */
    public boolean early() {
        return this != NONE;
    }
}
