package io.zmux.seal;

import java.net.SocketAddress;

/**
 * The server's host: it decides who may establish. {@code src} may be null. An exception refuses the
 * carrier with the reason {@code gate_error} or {@code commit}, with the exception as the
 * {@link io.zmux.CarrierRejectedException}'s cause.
 */
public interface Gate {
    /**
     * What the host knows of a Handle: its pre-shared key and, optionally, the static key its clients pin; null when
     * the Handle is unknown (the reason {@code unknown_handle}). Runs before any authentication, for whoever sends a
     * Handle, and has no side effect. A host negatively caches what it looks up, unknown Handles included.
     */
    Resolution resolve(byte[] handle, SocketAddress src) throws Exception;

    /**
     * The node credential for message 2, null for none. {@code handle} is empty on a Profile without a key;
     * {@code profile} is the handshake's; {@code staticKeyId} is the {@link KeyId#staticKeyId KeyId} of the server's
     * static public key of the handshake, which the credential is to name.
     */
    Credential credential(byte[] handle, Profile profile, byte[] staticKeyId, SocketAddress src) throws Exception;

    /**
     * Accepts a client after message 3 verified, and after the {@link ServerConfig#anchor()} judged it when there is
     * one; {@code request} holds the Handle and the client's whole {@link Peer}. Any server state that should exist only
     * after a successful handshake is committed here; a one-time token is consumed idempotently for one client key.
     * {@link Peer#staticKeyId()} names the server key of the handshake. The result is the session's host value
     * ({@link Peer#value()}); an exception refuses the carrier.
     * A {@link RefusalException} reaches the peer as an application close with its code and reason. For any other
     * exception the peer receives CONNECTION_REFUSED if message 2 carried the session parameters, and nothing
     * otherwise.
     *
     * <p>The handshake deadline is checked before the call and does not bound it: once it starts, the listener waits
     * for its result however long it takes. An implementation that may block (a database or a remote service) must bound
     * its own time and throw when the bound passes. Closing the listener or its event loop ends the carrier at once and
     * interrupts the calling thread; the result still decides what the host holds. A call that returns made a new
     * session, and {@link io.zmux.ListenerConfig#onAbandon()} is called once for it, as for every session that {@link
     * io.zmux.ZmuxListener#accept()} never returns: state registered here is released there. A call that throws must
     * leave nothing to release.
     */
    Object commit(CommitRequest request, SocketAddress src) throws Exception;
}
