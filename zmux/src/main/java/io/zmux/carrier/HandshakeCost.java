package io.zmux.carrier;

import io.zmux.internal.core.HandshakeReceipts;

/**
 * What the handshakes that ran on a carrier before its session wrote and paid for: an opaque value that a layer above
 * passes on as it is. The session takes it over, whole or not at all, when the carrier attaches: it pays the same
 * padding from its own accounts of the same names, and refuses the carrier when they cannot.
 */
public sealed interface HandshakeCost permits HandshakeReceipts {
    /** No handshake wrote anything. */
    static HandshakeCost none() { return HandshakeReceipts.NONE; }
}
