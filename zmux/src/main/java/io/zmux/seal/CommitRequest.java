package io.zmux.seal;

/**
 * The gate's record of one handshake, which {@link Gate#commit} commits; unrelated to the carrier
 * admission of a listener ({@link io.zmux.Admission}).
 *
 * @param handle the Handle; empty on a Profile without a pre-shared key
 * @param peer the client as the handshake established it: its static key, credential, verdict, application
 *     data, the two PQ facts and the server key of the handshake ({@link Peer#staticKeyId()}); its value is null until the
 *     commit returns one
 */
public record CommitRequest(byte[] handle, Peer peer) {
    public CommitRequest {
        handle = handle == null ? new byte[0] : handle.clone();
        java.util.Objects.requireNonNull(peer, "peer");
    }

    @Override public byte[] handle() { return handle.clone(); }

    @Override
    public boolean equals(Object o) {
        return o instanceof CommitRequest a && java.util.Arrays.equals(handle, a.handle) && peer.equals(a.peer);
    }

    @Override
    public int hashCode() { return java.util.Arrays.hashCode(handle) * 31 + peer.hashCode(); }

    @Override
    public String toString() { return "CommitRequest[handle of " + handle.length + " bytes, " + peer + "]"; }
}
