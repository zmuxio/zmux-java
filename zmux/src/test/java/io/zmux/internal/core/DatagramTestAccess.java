package io.zmux.internal.core;

/** Test access to datagram arrival. */
public final class DatagramTestAccess {
    private DatagramTestAccess() {}

    /** A datagram of st (null: of the session) arrives; on the loop. */
    public static void arrive(Session core, Stream st, byte[] payload) { core.datagrams().received(st, payload); }
}
