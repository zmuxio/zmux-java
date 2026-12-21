package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import org.junit.jupiter.api.Test;

class WriteFailureWaitTest {
    private static Session singlePathWithInboundLanes() {
        Session s = new Session(CoreConfig.defaults(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, false, true, false);
        s.pipes().attachBootstrap(info, info);
        Poke.set(s, "peerSeen", true); Poke.set(s, "paramsWritten", true); Poke.set(s, "established", true);
        Poke.set(s, "state", SessionState.ACTIVE);
        Pipe p = s.pipes.get(0);
        p.in().add(new Pipe.InLane(1, false, false));
        return s;
    }

    /** The only carrier's write failed while it may still read: lane 0 ending gracefully leaves lane 1 reading. */
    @Test void aLaneEndingGracefullyKeepsTheWaitWhileAnotherLaneReads() {
        Session s = singlePathWithInboundLanes();
        s.pipeWriteFailed(0, 0, new IOException("write failed"));
        assertNotNull(Poke.get(s, "pendingWriteFailure"));
        s.pipeEnded(0, 0, true, false, null, 0);
        assertEquals(SessionState.ACTIVE, s.state());
        assertNull(s.error());
        s.pipeEnded(0, 1, true, false, null, 0);
        assertEquals(SessionError.Kind.PIPES_LOST, s.error().kind());
    }
}
