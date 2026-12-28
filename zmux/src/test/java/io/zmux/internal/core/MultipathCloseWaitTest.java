package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

/**
 * In a multipath session the peer closes on the first CONNECTION_CLOSE it reads and discards what
 * arrives afterwards, so a close without error waits while data written on any lane is unacknowledged.
 */
class MultipathCloseWaitTest {
    /** A multipath session whose bootstrap pipe has written 10 unacknowledged bytes on the given lane. */
    private static Session unacked(long lane) {
        return unacked(lane, 10);
    }

    private static Session unacked(long lane, long idle) {
        Session s = PipeTargetTest.session(CoreConfig.builder().localIdleTimeout(idle * Time.SECOND)
                .test(new CoreConfig.TestHooks(true, null, 0, 10 * Time.MILLISECOND, java.util.Collections.emptyMap(), 0, null)));
        Poke.set(s, "feat", new Features(false, false, false, false, false, true, true, false, true, true, false, false, false, false, false));
        Pipe p = s.pipes.get(0);
        Pipe.OutLane ol = lane == 0 ? p.out().lanes.get(0) : new Pipe.OutLane(lane, new CarrierInfo(Framing.BYTES, false, false, false, false), true);
        if (lane != 0) p.out().lanes.add(ol);
        Poke.set(ol.tx, "pos", 10L);
        Poke.set(ol.tx, "elicitPos", 10L);
        return s;
    }

    @Test void closeWaitsForUnacknowledgedDataOnLaneOne() {
        Session s = unacked(1);
        s.close(0x10, null);
        assertTrue(s.life.waitingLanes(), "CONNECTION_CLOSE does not wait for 10 unacknowledged bytes on lane 1");
    }

    @Test void closeWaitsForUnacknowledgedDataOnLaneZero() {
        Session s = unacked(0);
        s.close(0x10, null);
        assertTrue(s.life.waitingLanes(), "CONNECTION_CLOSE does not wait for 10 unacknowledged bytes on lane 0");
    }

    @Test void lateAck() { checkWait(10, 0, 600, true, 600); }

    @Test void progressingAck() { checkWait(10, 0, 6000, true, 1500, 3000, 4500, 6000); }

    @Test void stalledAck() { checkWait(10, 0, 2000, false); }

    @Test void partialThenStalled() { checkWait(10, 0, 3200, false, 1200); }

    @Test void slowAckHitsIdleLimit() { checkWait(5, 0, 5000, false, 1500, 3000, 4500); }

    @Test void callerLimit() { checkWait(10, 1000, 900, false, 600); }

    private static void checkWait(long idle, long limit, long end, boolean covered, int... advances) {
        long ms = Time.MILLISECOND;
        Session s = unacked(1, idle);
        if (limit == 0) s.close(16, null);
        else s.closeBounded(16, null, limit * ms, 0);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l = p.out().lane(1);
        for (int at : advances) {
            s.handleTimeout(at * ms);
            assertEquals(SessionState.CLOSING, s.state());
            assertTrue(s.life.closeWait(), "premature close at " + at);
            Poke.set(l.ack, "acked", covered && at == end ? 10L : l.ack.acked() + 1);
            s.lanes.acked(p, l);
        }
        if (!covered) {
            s.handleTimeout(end * ms - 1);
            assertEquals(SessionState.CLOSING, s.state());
            assertTrue(s.life.closeWait());
        }
        s.handleTimeout(end * ms);
        assertTrue(s.life.closeNow());
        assertEquals(limit == 0 ? end * ms + Session.closeLimit : limit * ms, handOff(s));
    }

    private static long handOff(Session s) {
        return (long) Poke.get(s.life, "handOff");
    }

    @Test void aFailedPipeIsNoLongerWaitedFor() {
        Session s = unacked(1);
        s.close(0x10, null);
        assertTrue(s.life.waitingLanes());
        s.pipes.get(0).out().fail();
        s.checkLingerDone();
        assertFalse(s.life.waitingLanes(), "the wait outlives the only pipe it waits for");
    }

    @Test void unexpectedEofDuringTheAckWaitEndsTheLastPipeWithoutLinger() throws Exception {
        Session s = HeldFixture.session(false, 0);
        Stream stream = s.streams().openStream(true);
        s.sending().write(stream, ByteBuffer.allocate(32), false);
        HeldFixture.drain(s, 0);
        long now = s.now();
        s.close(0, null);
        assertTrue(s.life.waitingLanes());

        s.pipeEnded(0, 0, true, false, null, now);
        // No close or graceful removal preceded the EOF, so the paired output failed too.
        assertEquals(SessionState.CLOSED, s.state());
    }

    @Test void failedReplyWithoutHalfClose() throws Exception {
        failedReply(false);
    }

    @Test void failedReplyBeforePeerFin() throws Exception {
        failedReply(true);
    }

    private static void failedReply(boolean halfClose) throws Exception {
        Session[] pair = HeldFixture.pair(false, 0);
        Session closer = pair[0], s = pair[1];
        closer.close(0, null);
        HeldFixture.transfer(closer, 0, s);
        // On a half-closeable carrier the FIN may arrive after the write result.
        if (halfClose) closer.outputShut(0, 0, closer.now());
        assertTrue(s.pipes.get(0).in().closeRead());
        assertFalse(s.pipes.get(0).in().ended());
        Batch reply = new Batch();
        assertTrue(s.pollTransmit(0, 0, reply, Session.DEFAULT_BATCH, s.now()));
        assertFalse(s.life.closePending());
        assertFalse(s.closeHandedOff());

        s.writeDone(reply, new IOException("broken pipe"), s.now());
        assertEquals(SessionState.CLOSED, s.state());
        if (halfClose) {
            s.pipeEnded(0, 0, true, false, null, s.now());
            assertEquals(SessionState.CLOSED, s.state());
        }
    }
}
