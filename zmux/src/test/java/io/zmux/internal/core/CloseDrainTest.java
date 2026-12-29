package io.zmux.internal.core;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.DrainOutcome;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.RepeatedTest;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The drain of unread data after the peer's CONNECTION_CLOSE, at the core. */
@Timeout(30)
class CloseDrainTest {
    /** a writes n bytes on a stream; b receives them; returns b's stream, accepted when accept is set. */
    private static Stream[] setUp(Session a, Session b, int n, boolean accept) throws Exception {
        HeldControlTest.pump(a, b);
        Stream st = a.streams().openStream(true);
        a.sending().write(st, ByteBuffer.wrap(new byte[n]), false);
        HeldControlTest.pump(a, b);
        Stream in = accept ? b.streams().acceptStream(true) : null;
        if (accept) assertNotNull(in);
        return new Stream[] {st, in};
    }

    /** A session without pipe acknowledgement, whose peer may end it by ending the carrier. */
    private static Session unacked(CoreConfig.Role role) {
        CoreConfig.Builder c = CoreConfig.builder().role(role).transportRole(role);
        c.local().present &= ~(io.zmux.internal.wire.TransportParams.PIPE_ACK | io.zmux.internal.wire.TransportParams.ACK_THRESHOLD | io.zmux.internal.wire.TransportParams.ACK_DELAY | io.zmux.internal.wire.TransportParams.LANES);
        Session s = new Session(c.build(), 0);
        CarrierInfo info = new CarrierInfo(Framing.BYTES, false, true, false, true);
        s.attachBootstrap(info, info);
        return s;
    }

    private static Session a() { return HeldControlTest.session(CoreConfig.Role.INITIATOR); }
    private static Session b() { return HeldControlTest.session(CoreConfig.Role.RESPONDER); }

    /** a closes; b reads the close, then a's FIN arrives and b's write side is shut. */
    private static void peerCloses(Session a, Session b) throws Exception {
        a.close(0x2a, "bye".getBytes(UTF_8));
        HeldControlTest.pump(a, b);
        b.pipeEnded(0, 0, true, false, null, 0);
        b.outputShut(0, 0, 0);
    }

    @RepeatedTest(200) void crossedClosesPreserveBothTheLocalVerdictAndPeerRejection() throws Exception {
        Session a = a(), b = b();
        HeldControlTest.pump(a, b);
        a.close(0, new byte[0]);
        b.close(7, "declined".getBytes(UTF_8));
        HeldControlTest.pump(a, b);
        assertEquals(SessionError.application(0, "", false), a.error());
        assertEquals(SessionError.application(7, "declined", true), a.shutdownError());
        assertEquals(DrainOutcome.HANDED_OFF, a.drainOutcome());
        a.finishClose();
        b.finishClose();
    }

    @RepeatedTest(200) void peerRejectionAfterTerminationCannotChangeShutdown() throws Exception {
        Session a = a(), b = b();
        HeldControlTest.pump(a, b);
        a.close(0, new byte[0]);
        a.finishClose();
        assertEquals(SessionState.CLOSED, a.state());
        var late = new io.zmux.internal.wire.Frame();
        late.application = true;
        late.code = 7;
        late.src = ByteBuffer.allocate(0);
        a.onClose(late);
        assertEquals(SessionError.application(0, "", false), a.shutdownError());
        b.finishClose();
    }

    @RepeatedTest(200) void peerCloseAcrossTheFinalCarrierCompletion() throws Exception {
        for (boolean finOnly : new boolean[]{true, false}) {
            for (int order = 0; order < 4; order++) {
                Session a = a(), b = b();
                Stream out = setUp(b, a, 1, true)[0];
                if (!finOnly) b.sending().write(out, ByteBuffer.wrap(new byte[]{1}), false);
                b.sending().finish(out);
                Batch last = new Batch();
                assertTrue(b.pollTransmit(0, 0, last, Session.DEFAULT_BATCH, 0));
                if (order == 0) b.writeDone(last, null, 0);
                a.close(0, new byte[0]);
                HeldControlTest.pump(a, b);
                assertTrue(b.error().remote());
                if (order != 0) {
                    assertEquals(DrainOutcome.PENDING, b.drainOutcome());
                    if (order == 3) b.finishClose();
                    b.writeDone(last, order == 2 ? new java.io.IOException("lost") : null, 0);
                }
                assertEquals(order < 2 ? DrainOutcome.HANDED_OFF : DrainOutcome.UNKNOWN, b.drainOutcome());
                b.finishClose();
                a.finishClose();
            }
        }
    }

    @Test void unreadDataHoldsTheEndUntilItIsRead() throws Exception {
        Session a = a(), b = b();
        Stream in = setUp(a, b, 100, true)[1];
        peerCloses(a, b);
        assertEquals(SessionState.CLOSING, b.state(), "the accepted stream's data is still unread");
        ByteBuffer dst = ByteBuffer.allocate(200);
        assertEquals(100, b.receiving().read(in, dst).n());
        b.handleTimeout(DeadlineFixture.next(b));
        assertEquals(SessionState.CLOSED, b.state(), "the last read ends the drain");
    }

    @Test void eofBeforeLocalShutdownStillReleasesTheCarrierDuringReadDrain() throws Exception {
        Session a = a(), b = b();
        Stream in = setUp(a, b, 100, true)[1];
        a.close(0x2a, "bye".getBytes(UTF_8));
        HeldControlTest.pump(a, b);
        assertEquals(List.of(new Action(Action.Kind.SHUTDOWN, 0, 0, Action.DIR_OUT)), takeActions(b));

        b.pipeEnded(0, 0, true, false, null, 0);
        assertTrue(takeActions(b).isEmpty(), "local shutdown is still pending");
        b.outputShut(0, 0, 0);
        assertEquals(List.of(new Action(Action.Kind.CLOSE, 0, 0, Action.DIR_BIDI)), takeActions(b));
        assertEquals(SessionState.CLOSING, b.state());
        assertEquals(100, b.receiving().read(in, ByteBuffer.allocate(100)).n());

        b.handleTimeout(DeadlineFixture.next(b));
        assertEquals(SessionState.CLOSED, b.state());
        assertTrue(takeActions(b).isEmpty(), "the drain must not close the same carrier twice");
    }

    @Test void theCarrierWaitsForEveryOutboundLaneToShut() throws Exception {
        Session a = a(), b = b();
        setUp(a, b, 100, true);
        var info = b.pipes.get(0).out().lane(0).st.info();
        b.pipes.get(0).out().add(new Pipe.OutLane(1, info, true));

        a.close(0x2a, "bye".getBytes(UTF_8));
        HeldControlTest.pump(a, b);
        assertEquals(List.of(new Action(Action.Kind.SHUTDOWN, 0, 0, Action.DIR_OUT),
                new Action(Action.Kind.SHUTDOWN, 0, 1, Action.DIR_OUT)), takeActions(b));
        b.outputShut(0, 0, 0);
        assertFalse(b.closeHandedOff(), "the second lane still owes its shutdown");
        assertTrue(takeActions(b).isEmpty());

        b.outputShut(0, 1, 0);
        assertTrue(b.closeHandedOff());
        assertEquals(List.of(new Action(Action.Kind.CLOSE, 0, 0, Action.DIR_BIDI)), takeActions(b));
        b.pipeEnded(0, 0, true, false, null, 0);
        assertTrue(takeActions(b).isEmpty(), "a later EOF has no second close to issue");

        b.handleTimeout(2 * Time.SECOND);
        assertEquals(SessionState.CLOSED, b.state());
        assertTrue(takeActions(b).isEmpty(), "the drain timeout has no carrier left to abort");
    }

    private static List<Action> takeActions(Session session) {
        var actions = new ArrayList<Action>();
        session.outbox().takeActions(actions);
        return actions;
    }

    @Test void theLastWriteStartsLingerEvenWithShutdownPending() throws Exception {
        Session a = a(), b = b();
        Stream in = setUp(a, b, 100, true)[1];
        a.close(0x2a, "bye".getBytes(UTF_8));
        HeldControlTest.pump(a, b);
        b.pipeEnded(0, 0, true, false, null, 0); // b's write side never reports its shutdown
        assertFalse(b.closeHandedOff());
        long linger = b.lingerTimeout();
        assertEquals(linger, DeadlineFixture.next(b));
        b.handleTimeout(linger - 1);
        assertEquals(SessionState.CLOSING, b.state());
        b.handleTimeout(linger);
        assertEquals(SessionState.CLOSING, b.state(), "the unread data still holds the session");
        b.handleTimeout(Session.closeLimit);
        assertTrue(b.closeHandedOff());
        assertEquals(2 * Time.SECOND, DeadlineFixture.next(b));
        assertEquals(100, b.receiving().read(in, ByteBuffer.allocate(200)).n());
        b.handleTimeout(DeadlineFixture.next(b));
        assertEquals(SessionState.CLOSED, b.state());
    }

    /** Bytes pushed to the receive lane and not consumed there are unread too. */
    @Test void dataOnTheReceiveLaneIsUnreadUntilConsumed() throws Exception {
        Session a = a(), b = b();
        Stream in = setUp(a, b, 100, true)[1];
        assertNotNull(b.receiving().push(in, 1000));
        peerCloses(a, b);
        assertEquals(SessionState.CLOSING, b.state(), "the lane holds unconsumed bytes");
        b.receiving().laneConsumed(in, 100, 0);
        b.handleTimeout(DeadlineFixture.next(b));
        assertEquals(SessionState.CLOSED, b.state());
    }

    @Test void stoppingAQueuedStreamKeepsItsOfferUntilAcceptanceOrDiscard() throws Exception {
        for (boolean local : new boolean[]{false, true}) {
            Session a = a(), b = b();
            setUp(a, b, 100, false);
            Stream queued = b.streams().get(0);
            peerCloses(a, b);
            b.receiving().stop(queued, 0);
            b.receiving().stop(queued, 0);
            assertTrue(b.streams().unreadHeld());
            assertEquals(0, b.statsSnapshot().gauges().recvBuffered());
            if (local) b.close(0, new byte[0]);
            else assertSame(queued, b.streams().acceptStream(true));
            assertFalse(b.streams().unreadHeld());
            if (b.state() == SessionState.CLOSING) b.handleTimeout(DeadlineFixture.next(b));
            assertEquals(SessionState.CLOSED, b.state());
        }
    }

    @Test void queuedStreamsSurvivePeerClose() throws Exception {
        Session a = a(), b = b();
        HeldControlTest.pump(a, b);
        Waiter waiter = Waiter.inert();
        b.streams().waitAccept(true, waiter);
        for (int i = 1; i <= 3; i++) {
            Stream out = a.streams().openStream(true);
            if (i == 3) {
                a.sending().write(out, ByteBuffer.allocate(1), false);
                HeldControlTest.pump(a, b);
                a.sending().reset(out, 7);
            }
            else a.sending().write(out, ByteBuffer.wrap(new byte[] {(byte) i}), true);
            HeldControlTest.pump(a, b);
        }
        peerCloses(a, b);
        b.streams().cancelAcceptWait(true, waiter);
        for (int i = 1; i <= 2; i++) {
            Stream in = b.streams().acceptStream(true);
            assertNotNull(in);
            assertEquals(b.error(), assertThrows(CoreException.class,
                    () -> b.sending().write(in, ByteBuffer.allocate(1), false)).sessionError());
            ByteBuffer buf = ByteBuffer.allocate(1);
            assertTrue(b.receiving().read(in, buf).fin());
            assertEquals(i, buf.get(0));
        }
        Stream reset = b.streams().acceptStream(true);
        assertNotNull(reset);
        assertEquals(7, assertThrows(CoreException.class,
                () -> b.receiving().read(reset, ByteBuffer.allocate(1))).streamError().code());
        assertNull(b.streams().acceptStream(true));
        assertEquals(42, b.error().code());
        b.handleTimeout(DeadlineFixture.next(b));
        assertEquals(SessionState.CLOSED, b.state());
    }

    @Test void localCloseDropsOnlyQueuedStreamsDuringDrain() throws Exception {
        Session a = a(), b = b();
        Stream in = setUp(a, b, 100, true)[1];
        setUp(a, b, 100, false);
        peerCloses(a, b);
        b.close(0, new byte[0]);
        assertNull(b.streams().acceptStream(true));
        assertEquals(100, b.statsSnapshot().gauges().recvBuffered());
        assertTrue(b.streams().unreadHeld());
        assertEquals(100, b.receiving().read(in, ByteBuffer.allocate(100)).n());
        b.handleTimeout(DeadlineFixture.next(b));
        assertEquals(SessionState.CLOSED, b.state());
    }

    @Test void queuedDrainDeadlinesAndLocalClose() throws Exception {
        for (int mode = 0; mode < 3; mode++) {
            Session a = a();
            var role = CoreConfig.Role.RESPONDER;
            Session b = new Session(CoreConfig.builder().role(role).transportRole(role)
                    .localIdleTimeout(3 * Time.SECOND).build(), 0);
            CarrierInfo info = new CarrierInfo(Framing.BYTES, false, true, false, true);
            b.attachBootstrap(info, info);
            setUp(a, b, 100, false);
            setUp(a, b, 100, false);
            peerCloses(a, b);
            assertEquals(2, b.statsSnapshot().gauges().streamsActive());
            assertEquals(200, b.statsSnapshot().gauges().recvBuffered());
            assertTrue(b.streams().unreadHeld());
            if (mode == 0) {
                b.handleTimeout(2 * Time.SECOND - 1);
                assertEquals(SessionState.CLOSING, b.state());
                assertEquals(2, b.statsSnapshot().gauges().streamsActive());
                b.handleTimeout(2 * Time.SECOND);
            } else if (mode == 1) {
                b.handleTimeout(1500 * Time.MILLISECOND);
                assertNotNull(b.streams().acceptStream(true));
                b.handleTimeout(3 * Time.SECOND - 1);
                assertEquals(SessionState.CLOSING, b.state());
                b.handleTimeout(3 * Time.SECOND);
            } else b.close(0, new byte[0]);
            assertNull(b.streams().acceptStream(true));
            assertEquals(SessionState.CLOSED, b.state());
            assertFalse(b.streams().unreadHeld());
            assertEquals(0, b.statsSnapshot().gauges().streamsActive());
            assertTrue(b.streams().snapshot().stream().allMatch(st -> st.accepted));
            assertEquals(0, b.statsSnapshot().gauges().recvBuffered());
        }
    }

    /** A peer that ends its carrier without CONNECTION_CLOSE starts no drain. */
    @Test void anEndWithoutTheCloseFrameStartsNoDrain() throws Exception {
        Session a = a(), b = unacked(CoreConfig.Role.RESPONDER);
        setUp(a, b, 100, true);
        b.pipeEnded(0, 0, true, false, null, 0);
        assertEquals(SessionError.Kind.IDLE, b.error().kind(), "the peer's end without CONNECTION_CLOSE");
        assertTrue(b.error().remote());
        b.outputShut(0, 0, 0);
        assertEquals(SessionState.CLOSED, b.state(), "unread data holds only after the peer's close");
    }

    private static void failWrite(Session s, Stream outbound, Throwable cause) throws Exception {
        s.sending().write(outbound, ByteBuffer.wrap(new byte[] {1}), false);
        Batch batch = new Batch();
        assertTrue(s.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 0));
        s.writeDone(batch, cause, 0);
    }

    @Test void aLaneZeroWriteFailureLetsThePeerCloseThrough() throws Exception {
        Session a = a(), b = b();
        Stream outbound = setUp(b, a, 1, true)[0];
        a.close(9, new byte[0]);
        failWrite(b, outbound, new java.io.IOException("write failed"));
        // Deliver the peer's queued close only after the local write has failed.
        HeldControlTest.pump(a, b);
        assertEquals(SessionError.application(9, "", true), b.error());
    }

    @Test void aLaneZeroWriteFailureFallsBackToTheOriginalCause() throws Exception {
        for (boolean eof : new boolean[] {false, true}) {
            Session a = a(), b = b();
            Stream outbound = setUp(b, a, 1, true)[0];
            var cause = new java.io.IOException("write failed");
            failWrite(b, outbound, cause);
            assertNull(b.error());
            assertFalse(b.pollTransmit(0, 0, new Batch(), Session.DEFAULT_BATCH, 0));
            long deadline = b.lingerTimeout();
            assertEquals(deadline, DeadlineFixture.next(b));
            b.handleTimeout(deadline - 1);
            assertNull(b.error());
            if (eof) b.pipeEnded(0, 0, true, false, null, deadline - 1);
            else b.handleTimeout(deadline);
            assertEquals(SessionState.CLOSED, b.state());
            assertEquals(SessionError.Kind.PIPES_LOST, b.error().kind());
            assertSame(cause, b.error().cause());
        }
    }

    /** Without a live outbound pipe the peer's close still drains, lingering from its processing. */
    @Test void aPeersCloseWithoutAnOutboundPipeStillDrains() throws Exception {
        Session a = a(), b = b();
        setUp(a, b, 100, true);
        b.pipes.get(0).out().fail(); // The outbound side is gone, the inbound one still reads.
        b.setNow(1_000);
        a.close(0x2a, "bye".getBytes(UTF_8));
        HeldControlTest.pump(a, b);
        assertEquals(SessionState.CLOSING, b.state(), "the close was read; the drain runs");
        assertTrue(DeadlineFixture.next(b) <= 1_000 + b.lingerTimeout(), "carrier linger starts at the peer close");
    }

    @Test void readProgressSurvivesCarrierLinger() throws Exception {
        Session a = a(), b = b();
        Stream in = setUp(a, b, 6, true)[1];
        a.close(16, new byte[0]);
        HeldControlTest.pump(a, b);
        b.outputShut(0, 0, 0);
        for (int i = 1; i <= 6; i++) {
            b.handleTimeout(i * 1100L * Time.MILLISECOND);
            assertEquals(SessionState.CLOSING, b.state());
            assertEquals(1, b.receiving().read(in, ByteBuffer.allocate(1)).n());
        }
        b.handleTimeout(DeadlineFixture.next(b));
        assertEquals(SessionState.CLOSED, b.state());
    }
}
