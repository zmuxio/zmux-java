package io.zmux.internal.core;

/** Reads core state for tests outside this package. */
public final class CoreProbe {
    private CoreProbe() {}

    /** Stop accepted and queued input on the owner after the test has finished reading. */
    public static void discardInput(Session session, io.zmux.internal.loop.LaneTable lanes) {
        var streams = session.streams();
        while (streams.acceptStream(true) != null) { /* include queued bidirectional streams */ }
        while (streams.acceptStream(false) != null) { /* include queued unidirectional streams */ }
        // Stopping the last receiving part can remove its stream from the live table.
        var live = new java.util.ArrayList<Stream>();
        streams.live().forEach(live::add);
        for (var stream : live) lanes.stopReceiving(stream, 0);
    }

    /** The stream credit the peer granted this session for its own streams of one type. */
    public static long peerStreamCredit(Session s, boolean bidi) {
        return s.streams().localLimit(bidi ? 0 : 1);
    }

    /** A stream of the peer's whose reply may take this many bytes. */
    public static Stream peerStream(Session s, long credit) throws Exception {
        var stream = s.streams().lookup(0, true);
        stream.snd.credit(credit);
        return stream;
    }

    /** Sends a PIPE_ACK at the next write, as a PIPE_PING answered or a pipe ending would. */
    public static void ackNow(Session s) {
        ack(s).ackNow();
        s.pipes().wakeWriters();
    }

    /** Whether a PIPE_ACK covering inbound bytes of a pipe the peer joined went out. */
    public static boolean joinedPipeAcked(Session s) {
        for (Pipe p : s.pipes().all()) {
            if (p.id == 0 || p.in() == null) continue;
            for (Pipe.InLane lane : p.in().lanes) if (lane.ack.reported() > 0) return true;
        }
        return false;
    }

    /** This endpoint's zmux_max_ack_delay. */
    public static long ackDelay(Session s) {
        return ack(s).delay();
    }

    /** The peer refused a local join for resources: the session's Join refusal backoff starts. On the owner. */
    public static void refuseJoinForResources(Session s) {
        s.mp().joins.refusedForResources();
    }

    /** Queues a PIPE_PING on a pipe, as the probe timer would. On the owner. */
    public static void ping(Session s, long pipe) {
        s.mp().health.requestPing(s.pipes().get(pipe), s.now());
        s.pipes().wakeWriters();
    }

    /** Whether a pipe has sent frames its peer has not acknowledged yet. On the owner. */
    public static boolean unacked(Session s, long pipe) {
        return s.pipes().get(pipe).mp().link.unacked();
    }

    /** Whether a caller waits for the peer's attachment proof of a joined pipe. */
    public static boolean peerAttachedWaiting(Session s) { return s.mp().peerAttachedWaiting(); }

    /**
     * Whether any attached pipe has a frame its peer has not acknowledged or a write its carrier has not completed:
     * either starts a stall clock. On the owner.
     */
    public static boolean anyStallPending(Session s) {
        for (Pipe p : s.pipes().all()) {
            if (p.mp() == null || p.mp().retired()) continue;
            if (p.mp().link.unacked() || s.mp().health.writeStall(p) != PathHealth.NO_STALL) return true;
        }
        return false;
    }

    private static AckEngine ack(Session s) {
        return (AckEngine) Poke.get((PathSession) s.path(), "ack");
    }
}
