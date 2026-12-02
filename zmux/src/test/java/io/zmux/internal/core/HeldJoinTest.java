package io.zmux.internal.core;

import static io.zmux.carrier.HandshakeShaper.UnitPlan.NONE;
import static io.zmux.internal.join.Framing.STREAM;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.HoldSource;
import io.zmux.internal.join.Acceptor;
import io.zmux.internal.join.Hello;
import io.zmux.internal.join.Kdf;
import io.zmux.internal.join.ReplyPayload;
import io.zmux.internal.join.SessionCrypto;
import io.zmux.internal.join.Mode;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.PipeStatus;
import io.zmux.internal.wire.TransportParams;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.EnumSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class HeldJoinTest {
    private static final CarrierInfo INFO = TraceRunner.INFO;

    private static Joins.JoinOptions options(int direction) {
        return Joins.JoinOptions.builder().dir(direction).in(INFO).out(INFO).mode(Mode.TRUSTED)
                .recvPriority(6).recvStandby(true).hold(true).build();
    }

    @Test void nonNegotiatedHoldDoesNotAllocateAJoin() throws Exception {
        Session s = CounterSemanticsTest.established();
        long next = s.path().nextPipeId();
        assertEquals(CoreException.Reason.NOT_NEGOTIATED, assertThrows(CoreException.class,
                () -> s.addPipe(options(2))).reason());
        assertEquals(next, s.path().nextPipeId());
        assertNull(s.pipes().get(next));
    }

    @Test void aHeldJoinCarriesNoFirstBatchOrReturnDataAndStaysHeldAfterConfirmation() throws Exception {
        exchange(2);
    }

    @Test void anUpOnlyHeldJoinKeepsTheHoldLocalAndSuppressesItsFirstBatch() throws Exception {
        exchange(0);
    }

    @Test void aReturnFrameAlreadyInFlightIsDeliveredAndCountedAfterLocalHold() throws Exception {
        Session a = CounterSemanticsTest.established(c -> {
            c.local().present |= TransportParams.PIPE_HOLD;
            c.local().locator = new byte[] {1};
        });
        long id = a.addPipe(options(2).toBuilder().hold(false).build());
        assertEquals("hello", a.joinPrepare(id, 0));
        byte[] wire = a.joinHello(id, STREAM, NONE, 0, 0);
        Hello hello = Hello.parseExact(wire, 0, wire.length, STREAM);
        var local = a.localParams();
        var peer = a.peerParams();
        byte[] secret = Kdf.sessionSecret(local.sessionNonce, peer.sessionNonce, new byte[0], new byte[32]);
        byte[] psk = Kdf.joinPsk(hello.suite(), secret, true, SessionCrypto.session(local.sessionCrypto, peer.sessionCrypto));
        Acceptor acceptor = Acceptor.accept(hello, STREAM, psk, null, null, true);
        // A STREAM for the first responder-initiated bidirectional stream, with an empty preamble.
        byte[] reply = acceptor.writeReply(new ReplyPayload(0, new byte[] {0x0a, 1, 2, 0, 42}, 0));
        a.setPipe(id, Tiers.PipeSettings.builder().hold(true).build());
        long arrivals = CounterSemanticsTest.snap(a).heldArrivals();
        assertEquals(Joins.Step.PROVEN, a.verifyReply(id, reply, 0, reply.length, 0).status());
        assertNotNull(a.joinFinish(id, NONE, 0, 0));
        assertEquals(arrivals + 1, CounterSemanticsTest.snap(a).heldArrivals());
        Stream incoming = a.streams().acceptStream(true);
        var read = ByteBuffer.allocate(1);
        assertEquals(1, a.receiving().read(incoming, read).n());
        assertEquals(42, read.get(0));
    }

    private static void exchange(int direction) throws Exception {
        Session[] ends = CounterSemanticsTest.establishedPair(c -> {
            c.local().present |= TransportParams.PIPE_HOLD | TransportParams.RESUME;
            c.local().resumeGraceMillis = 1000;
            c.local().locator = new byte[] {1};
            c.resume(Time.SECOND).joinEarlyHello(8192);
        });
        Session a = ends[0], b = ends[1];
        for (Session s : ends) {
            Stream stream = s.streams().openStream(true);
            s.sending().write(stream, ByteBuffer.wrap(new byte[] {42}), false);
        }
        a.pipeWriteFailed(0, 0, new java.io.IOException("bootstrap lost"));
        assertEquals(SessionState.SUSPENDED, a.state());
        long id = a.addPipe(options(direction));
        assertEquals("hello", a.joinPrepare(id, 0));
        byte[] hello = a.joinHello(id, STREAM, NONE, 0, 0);
        var opened = b.openHello(Hello.parseExact(hello, 0, hello.length, STREAM), STREAM, null);
        assertEquals(Joins.JoinResult.ACCEPTED, opened.result());
        Joins.PeerJoin join = opened.join();
        assertEquals(direction == 0 ? PipeStatus.AVAILABLE : PipeStatus.HELD, join.pipe().status());
        assertEquals(direction == 0 ? 0 : 6, join.pipe().priority());
        assertEquals(0, join.firstBatchBytes());

        var carrier = new Joins.JoinCarrier(true, true, INFO, INFO, false);
        var claimed = b.claimHello(join, carrier, NONE, 0, hello.length, Time.NEVER);
        assertEquals(Joins.JoinResult.ACCEPTED, claimed.result());
        byte[] reply = claimed.reply();
        assertEquals(Joins.Step.PROVEN, a.verifyReply(id, reply, 0, reply.length, 0).status());
        assertNull(a.pipes().get(id).mp().verified().frames());
        byte[] confirm = a.joinFinish(id, NONE, 0, 0).confirm();
        assertEquals(confirm.length, join.readConfirm(confirm, 0, confirm.length));
        assertEquals(Joins.JoinResult.ACCEPTED, b.confirmJoin(join).result());
        assertEquals(EnumSet.of(HoldSource.LOCAL), a.pipeStats(id, a.now(), a.now()).heldBy());
        assertEquals(direction == 0 ? EnumSet.noneOf(HoldSource.class) : EnumSet.of(HoldSource.PEER), b.pipeStats(id, b.now(), b.now()).heldBy());
        assertEquals(0, b.pipes().get(id).mp().effPrio());
        assertEquals(SessionState.SUSPENDED, a.state());
        if (direction == 2) {
            for (Session s : ends) {
                var batch = new Batch();
                assertTrue(s.pollTransmit(id, 0, batch, Session.DEFAULT_BATCH, 0));
                var frames = new ArrayList<HeldControlTest.Sent>();
                HeldControlTest.decode(BatchFixture.flat(batch), frames);
                assertTrue(frames.stream().anyMatch(f -> f.kind() == FrameKind.PIPE_PING));
                assertTrue(frames.stream().noneMatch(f -> f.kind() == FrameKind.STREAM || f.kind() == FrameKind.DATAGRAM));
                s.writeDone(batch, null, 0);
            }
        }
    }
}
