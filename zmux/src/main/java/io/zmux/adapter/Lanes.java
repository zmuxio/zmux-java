package io.zmux.adapter;

import io.zmux.ListenerLimits;

/** Accepts additional carrier lanes. */
public final class Lanes {
    private Lanes() {}

    /**
     * Hands a lane carrier, a further stream that the peer opened on a lane-capable connection, to the process: it
     * reads the lane header, routes the stream by its Lane Key over the sessions of the process, checks the
     * connection and closes a stream that names no session or pipe. It is one process-wide entry,
     * not a method of a session, since the stream names its session only through the Lane Key; a listener's
     * {@link io.zmux.adapter.ListenerAdapter#handle} accepts only lanes of its own sessions. A session with a
     * listener also follows that listener's stop when a lane arrives through this process-wide entry. The header is the carrier's first record:
     * it has {@link ListenerLimits#DEFAULT_FIRST_RECORD_TIMEOUT} to deliver it, else the carrier is closed as one
     * naming no pipe. The built-in QUIC adapter calls it itself.
     */
    public static void handleLane(io.zmux.carrier.PipeIo pipe) {
        io.zmux.internal.loop.ListenerHub.laneInput(java.util.Objects.requireNonNull(pipe, "pipe"));
    }
}
