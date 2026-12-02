package io.zmux.seal;

import java.net.SocketAddress;

/**
 * The server's host: it decides who may establish. {@code src} may be null. An exception refuses the
 * carrier with the reason {@code gate_error} or {@code commit}, with the exception as the
 * {@link io.zmux.CarrierRejectedException}'s cause.
 */
public interface Gate {
    /** The pre-shared key of a Handle, null when the Handle is unknown. Runs before any authentication and has no side effect. */
    byte[] resolve(byte[] handle, SocketAddress src) throws Exception;

    /**
     * The node credential for message 2, null for none. {@code handle} is empty on a Profile without a key;
     * {@code profile} is the handshake's.
     */
    Credential credential(byte[] handle, Profile profile, SocketAddress src) throws Exception;

    /**
     * Accepts a client after message 3 verified, and after the {@link ServerConfig#anchor()} judged it when there is
     * one; {@code request} holds the Handle and the client's whole {@link Peer}. Any server state that should exist only
     * after a successful handshake is committed here; a one-time token is consumed idempotently for one client key.
     * The result is the session's host value ({@link Peer#value()}); an exception refuses the carrier.
     * If message 2 carried the session parameters, the peer receives CONNECTION_REFUSED, or an
     * application close carrying the code and reason of a {@link RefusalException}.
     */
    Object commit(CommitRequest request, SocketAddress src) throws Exception;
}
