package io.zmux.internal.core;

import static io.zmux.carrier.HandshakeShaper.UnitPlan.NONE;
import static io.zmux.internal.join.Framing.STREAM;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.join.Hello;
import io.zmux.internal.join.Mode;
import io.zmux.Directions;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

import static io.zmux.internal.core.Time.MILLISECOND;
import static org.junit.jupiter.api.Assertions.*;

class RetainedRecoveryTest {
    @Test void slow() throws Exception { transfer(64 << 10, false); }
    @Test void pause() throws Exception { transfer(8 << 20, false); }
    @Test void exclusion() throws Exception { transfer(8 << 20, true); }

    private static void transfer(int rate, boolean exclude) throws Exception {
        var ends = CounterSemanticsTest.establishedPair(c -> c.keepAlive(CoreConfig.OFF));
        var a = ends[0];
        var b = ends[1];
        try {
            var up = new AckSimTest.Link(8 << 20, 5 * MILLISECOND);
            var down = new AckSimTest.Link(8 << 20, 5 * MILLISECOND);
            var client = new AckSimTest.End(a, up, Framing.BYTES, false);
            var server = new AckSimTest.End(b, down, Framing.BYTES, false);
            var st = a.streams().openStream(true);
            byte[] data = new byte[256 << 10];
            new Random(1).nextBytes(data);
            var got = ByteBuffer.allocate(data.length);
            assertEquals(1, a.sending().write(st, ByteBuffer.wrap(data, 0, 1), false));
            client.flush(MILLISECOND);
            server.deliver(10 * MILLISECOND, up);
            b.handleTimeout(50 * MILLISECOND);
            server.flush(50 * MILLISECOND);
            client.deliver(60 * MILLISECOND, down);
            up.dropAt = 100 * MILLISECOND;
            up.dropRate = rate;
            assertEquals(data.length - 1, a.sending().write(st, ByteBuffer.wrap(data, 1, data.length - 1), true));
            if (!exclude) up.free = up.dropAt + 2300 * MILLISECOND;
            client.flush(up.dropAt);
            if (exclude) {
                var limits = a.sessionPolicy().limits();
                var key = a.pipes.get(0).member().candidate();
                a.setSessionPolicy(new CoreSessionPolicy(1, limits, Map.of(key, Directions.RECEIVE)), false);
                assertTrue(st.snd.mp().ret.history.resendBytes() > 0);
                a.setSessionPolicy(new CoreSessionPolicy(2, limits), false);
            }
            Stream recv = null;
            boolean fin = false;
            for (long now = up.dropAt + MILLISECOND; now <= 12000 * MILLISECOND; now += MILLISECOND) {
                for (var end : ends) {
                    end.setNow(now);
                    if (DeadlineFixture.next(end) <= now) end.handleTimeout(now);
                    assertNull(end.error());
                }
                client.deliver(now, down);
                server.deliver(now, up);
                if (recv == null) recv = b.streams().acceptStream(true);
                if (recv != null && !fin) fin = b.receiving().read(recv, got).fin();
                client.flush(now);
                server.flush(now);
            }
            assertTrue(exclude || a.pipeStats(0, a.now(), a.now()).suspectCount() > 0);
            assertTrue(fin);
            assertArrayEquals(data, got.array());
            assertEquals(0, a.mp().retention.retained());
            assertEquals(0, st.stats().bytesSent() - data.length);
            assertEquals(0, CounterSemanticsTest.snap(a).bytesReinjected());
        } finally {
            for (var end : ends) end.finishClose();
        }
    }

    private static long join(Session a, Session b) throws Exception { return join(a, b, TraceRunner.INFO); }

    static long join(Session a, Session b, CarrierInfo info) throws Exception {
        long id = a.addPipe(Joins.JoinOptions.builder().dir(2).in(info).out(info).mode(Mode.TRUSTED).build());
        assertEquals("hello", a.joinPrepare(id, 0));
        byte[] hello = a.joinHello(id, STREAM, NONE, 0, 0);
        var join = b.openHello(Hello.parseExact(hello, 0, hello.length, STREAM), STREAM, null).join();
        var carrier = new Joins.JoinCarrier(true, true, info, info, false);
        byte[] reply = b.claimHello(join, carrier, NONE, 0, hello.length, Time.NEVER).reply();
        assertEquals(Joins.Step.PROVEN, a.verifyReply(id, reply, 0, reply.length, 0).status());
        byte[] confirm = a.joinFinish(id, NONE, 0, 0).confirm();
        assertEquals(confirm.length, join.readConfirm(confirm, 0, confirm.length));
        assertEquals(Joins.JoinResult.ACCEPTED, b.confirmJoin(join).result());
        return id;
    }

    private static byte[] transmit(Session from, long pipe, int limit) {
        var batch = new Batch();
        if (!from.pollTransmit(pipe, 0, batch, limit, from.now())) return new byte[0];
        byte[] wire = BatchFixture.flat(batch);
        from.writeDone(batch, null, from.now());
        return wire;
    }

    private static void deliver(Session to, long pipe, byte[] wire) {
        if (wire.length == 0) return;
        var buf = ByteBuffer.wrap(wire);
        assertEquals(wire.length, to.receive(pipe, 0, new ReadBuf(buf, null), buf, 0, wire.length, to.now()));
    }

    @Test void closeWaitsForSuspicionAndAckOfTheNewCopy() throws Exception {
        var ends = CounterSemanticsTest.establishedPair(c -> {
            c.local().locator = new byte[] {1};
            c.suspectFloor(3 * Time.SECOND);
        });
        var a = ends[0];
        var b = ends[1];
        try {
            var st = a.streams().openStream(true);
            byte[] data = new byte[4096];
            new Random(1).nextBytes(data);
            assertEquals(data.length, a.sending().write(st, ByteBuffer.wrap(data), true));
            assertTrue(transmit(a, 0, Session.DEFAULT_BATCH).length > 0);
            long alt = join(a, b);
            long start = a.now();
            a.close(16, null);
            var got = ByteBuffer.allocate(data.length);
            Stream recv = null;
            boolean fin = false;
            for (long ms = 1; ms < 5000 && a.life.closeWait(); ms++) {
                long now = start + ms * MILLISECOND;
                for (var end : ends) {
                    end.setNow(now);
                    if (DeadlineFixture.next(end) <= now) end.handleTimeout(now);
                }
                transmit(a, 0, Session.DEFAULT_BATCH); // Silent, with no write error.
                deliver(b, alt, transmit(a, alt, Session.DEFAULT_BATCH));
                if (recv == null) recv = b.streams().acceptStream(true);
                if (recv != null && !fin) fin = b.receiving().read(recv, got).fin();
                deliver(a, alt, transmit(b, alt, Session.DEFAULT_BATCH));
                deliver(a, 0, transmit(b, 0, Session.DEFAULT_BATCH));
            }
            assertTrue(a.now() - start >= 3 * Time.SECOND);
            assertTrue(a.life.closeNow());
            assertTrue(fin);
            assertArrayEquals(data, got.array());
            assertEquals(0, a.mp().retention.retained());
        } finally {
            for (var end : ends) end.finishClose();
        }
    }

    @Test void acknowledgedResetStillNeedsItsReliablePrefix() throws Exception {
        var ends = CounterSemanticsTest.establishedPair(c -> {});
        var a = ends[0];
        try {
            var st = a.streams().openStream(true);
            assertEquals(128, a.sending().write(st, ByteBuffer.allocate(128), false));
            a.sending().setReliableBoundary(st);
            transmit(a, 0, Session.DEFAULT_BATCH);
            long prefix = st.snd.sent();
            a.sending().reset(st, 42);
            transmit(a, 0, Session.DEFAULT_BATCH);
            assertEquals(prefix, st.snd.resetRel());
            var ret = a.mp().retention;
            var reset = FrameDesc.id(FrameDesc.Kind.RESET, st.id);
            ret.acked(reset);
            assertNotEquals(Stream.SEND_RESET_RECVD, st.snd.state());
            a.mp().health.makeSuspect(a.pipes.get(0));
            assertEquals(prefix, st.snd.mp().ret.history.resendBytes());
            assertFalse(ControlQueue.has(st, ControlQueue.RESET));
            var original = FrameDesc.stream(st.id, 0, prefix, false);
            ret.acked(original);
            assertEquals(Stream.SEND_RESET_RECVD, st.snd.state());
            ret.acked(reset);
            ret.acked(original);
            assertEquals(0, ret.retained());
        } finally {
            for (var end : ends) end.finishClose();
        }
    }

    @Test void resetWaitsForAnotherCarrier() throws Exception {
        var ends = CounterSemanticsTest.establishedPair(c -> c.local().locator = new byte[] {1});
        var a = ends[0];
        try {
            var st = a.streams().openStream(true);
            var p = a.pipes.get(0);
            a.sending().write(st, ByteBuffer.wrap(new byte[1]), false);
            transmit(a, 0, Session.DEFAULT_BATCH);
            a.sending().reset(st, 42);
            transmit(a, 0, Session.DEFAULT_BATCH);
            assertEquals(1, resets(p));
            a.mp().health.makeSuspect(p);
            transmit(a, 0, Session.DEFAULT_BATCH);
            assertEquals(1, resets(p));
            long alt = join(a, ends[1]);
            transmit(a, alt, Session.DEFAULT_BATCH);
            assertEquals(1, resets(a.pipes.get(alt)));
        } finally {
            for (var end : ends) end.finishClose();
        }
    }

    private static int resets(Pipe p) {
        int count = 0;
        for (var lane : p.out().lanes) {
            for (var entry : lane.log) if (entry.d.kind() == FrameDesc.Kind.RESET) count++;
        }
        return count;
    }

    @Test void failureAfterRecovery() throws Exception { failAfterRecovery(false); }
    @Test void partialCopyBeforeRecovery() throws Exception { failAfterRecovery(true); }

    private static void failAfterRecovery(boolean partial) throws Exception {
        var ends = CounterSemanticsTest.establishedPair(c -> c.local().locator = new byte[] {1});
        var a = ends[0];
        var b = ends[1];
        try {
            var st = a.streams().openStream(true);
            byte[] data = new byte[8192];
            new Random(1).nextBytes(data);
            Pipe p = a.pipes.get(0);
            a.mp().health.requestPing(p, a.now());
            byte[] probe = transmit(a, 0, Session.DEFAULT_BATCH);
            assertTrue(probe.length > 0);
            long ack = p.out().lanes.getFirst().tx.pos();
            assertEquals(8192, a.sending().write(st, ByteBuffer.wrap(data), true));
            assertTrue(transmit(a, 0, Session.DEFAULT_BATCH).length >= 8192);
            assertTrue(st.snd.finSent());
            long alt = join(a, b);
            a.mp().health.makeSuspect(p);
            var slot = st.snd.mp().ret;
            if (partial) {
                deliver(b, alt, transmit(a, alt, 1024));
                assertTrue(slot.history.resendBytes() > 0 && slot.history.resendBytes() < 8192);
            }
            a.setNow(10 * MILLISECOND);
            deliver(b, 0, probe);
            a.mp().ackEntry(a.pipes.get(alt), 0, 0, ack, 0);
            assertEquals(Attach.OUT_ACTIVE, p.mp().out());
            assertEquals(0, slot.history.resendBytes());
            assertFalse(slot.finResend());
            if (partial) a.mp().health.makeSuspect(p);
            a.pipeWriteFailed(0, 0, new java.io.IOException("lost"));
            for (long now = 11 * MILLISECOND; now <= Time.SECOND; now += MILLISECOND) {
                for (Session end : ends) end.handleTimeout(now);
                deliver(b, alt, transmit(a, alt, Session.DEFAULT_BATCH));
                deliver(a, alt, transmit(b, alt, Session.DEFAULT_BATCH));
            }
            var got = ByteBuffer.allocate(data.length);
            assertTrue(b.receiving().read(b.streams().acceptStream(true), got).fin());
            assertArrayEquals(data, got.array());
            assertEquals(data.length + 8192, st.stats().bytesSent());
            assertEquals(0, a.mp().retention.retained());
        } finally {
            for (var end : ends) end.finishClose();
        }
    }
}
