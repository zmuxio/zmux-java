package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The close wait (SPEC.md 6.5 step 1) holds CONNECTION_CLOSE for the PIPE_ACK of unacknowledged data. Once
 * every inbound lane has ended no acknowledgement can arrive, so the wait ends at once rather than at its
 * bound: the clock never moves in these tests.
 */
@Timeout(30)
class CloseWaitNoInboundTest {
    private static Session[] pairWithLaneData() throws Exception {
        Session a = HeldControlTest.session(CoreConfig.Role.INITIATOR);
        Session b = HeldControlTest.session(CoreConfig.Role.RESPONDER);
        HeldControlTest.pump(a, b);
        assertTrue(a.established() && b.established());
        CloseWaitSimTest.lane(a, b);
        long t0 = Time.SECOND;
        a.setNow(t0);
        Stream st = a.streams().openStream(true);
        a.streams.setPriority(st, 3, true);
        a.sending().write(st, ByteBuffer.allocate(8 << 10), false);
        Batch batch = new Batch();
        for (int lane = 0; lane < 2; lane++) {
            for (int i = 0; i < 1000 && a.pollTransmit(0, lane, batch, Session.DEFAULT_BATCH, t0); i++) a.writeDone(batch, null, t0);
        }
        assertTrue(a.pipes.get(0).out().lane(1).tx.pos() > 0, "the data went on lane 1");
        return new Session[] {a, b};
    }

    private static void endInbound(Session s, long t) {
        for (Pipe.InLane l : s.pipes.get(0).in().lanes.toArray(new Pipe.InLane[0])) s.pipeEnded(0, l.lane, true, false, null, t);
    }

    private static boolean closeGoesOut(Session s, long t) {
        Batch batch = new Batch();
        return s.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, t) && !s.life.closePending();
    }

    @Test void theInboundEndingDuringTheWaitEndsTheWait() throws Exception {
        Session a = pairWithLaneData()[0];
        long t = a.now();
        a.close(0, new byte[0]);
        assertTrue(a.life.waitingLanes(), "the close waits for lane 1");
        endInbound(a, t);
        assertFalse(a.life.waitingLanes(), "the wait ends with the last inbound lane");
        assertTrue(closeGoesOut(a, t), "CONNECTION_CLOSE is written without the clock moving");
    }
}
