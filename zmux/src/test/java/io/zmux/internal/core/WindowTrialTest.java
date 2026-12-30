package io.zmux.internal.core;

import static io.zmux.internal.core.Time.MILLISECOND;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.TransportParams;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Input, reading and control output are separate turns on a virtual clock. */
@Timeout(30)
class WindowTrialTest {
    private static final int W = 16 << 10;
    private static final int LARGE = 4 << 20;
    private static final long LIMIT = 128L << 20;
    private final MemoryBudget budget = new MemoryBudget(LIMIT, null);
    private final ByteBuffer sink = ByteBuffer.allocate(W);
    private Session s;

    @AfterEach void close() {
        if (s != null) s.finishClose();
        assertEquals(0, budget.used());
    }

    private void start(int stream, int conn, boolean predicate) throws Exception {
        start(stream, conn, predicate, true, 0);
    }

    private void start(int stream, int conn, boolean predicate, boolean reserved, long cap) throws Exception {
        var builder = CoreConfig.builder().role(CoreConfig.Role.INITIATOR).transportRole(CoreConfig.Role.INITIATOR)
                .windowPredicate(predicate).streamWindowCap(cap);
        if (reserved) builder.budget(budget);
        configure(builder, stream, conn);
        s = new Session(builder.build(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
        s.attachBootstrap(info, info);
        var peer = HeldControlTest.session(CoreConfig.Role.RESPONDER);
        try { HeldControlTest.pump(s, peer); }
        finally { peer.finishClose(); }
        assertTrue(s.established());
    }

    private static void configure(CoreConfig.Builder builder, int stream, int conn) {
        var params = builder.local();
        params.present &= ~TransportParams.PREAMBLE;
        params.maxStreamDataBidiLocal = params.maxStreamDataBidiRemote = stream;
        params.initialMaxData = conn;
    }

    private void multipath(int stream, int conn) throws Exception {
        var ends = CounterSemanticsTest.establishedPair(builder -> {
            configure(builder, stream, conn);
            builder.budget(budget).probation(0).streamWindowCap(8 * W);
        });
        s = ends[0];
        ends[1].finishClose();
        Poke.set(s.rx, "rxPipe", s.pipes.get(0));
    }

    private Stream input(long id, long off, int n, boolean fin) throws Exception {
        var f = new Frame();
        f.streamId = id;
        f.offset = off;
        f.fin = fin;
        f.dataLen = n;
        f.src = ByteBuffer.allocate(n);
        if (n != 0) f.src.put(0, (byte) 42);
        var owner = new ReadBuf(f.src, null);
        try { s.recv.onStream(f, owner); }
        finally { owner.unref(); }
        return s.streams.lookup(id, true);
    }

    private Stream feed(long id, int n, int ms) throws Exception {
        s.setNow(s.now() + ms * MILLISECOND);
        var st = s.streams.lookup(id, true);
        input(id, st.rcv.highest(), n, false);
        assertEquals(n, s.recv.read(st, sink.clear().limit(n)).n());
        return st;
    }

    private Batch publish() {
        var batch = new Batch();
        var writer = new RecordWriter();
        writer.init(batch, Framing.RECORDS, 65535, Session.DEFAULT_BATCH);
        s.tx.writeControl(writer, s.pipes.get(0));
        writer.end();
        return batch;
    }

    private void rounds(long id, int count, int n, int ms) throws Exception {
        for (int i = 0; i < count; i++) {
            feed(id, n, ms);
            publish();
        }
    }

    private Stream begin() throws Exception {
        rounds(1, 3, W, 100);
        return s.streams.lookup(1, true);
    }

    private void halves(int count) throws Exception { rounds(1, count, W / 2, 50); }

    private void sessionWindow(long expected) {
        assertEquals(expected, s.conn.window());
        assertEquals(expected, s.conn.fundedWindow());
    }

    private long proposal() {
        long target = s.tuner.proposal();
        assertEquals(2 * W, target);
        assertEquals(W, s.tuner.increase(target));
        return target;
    }

    @ParameterizedTest
    @CsvSource({"8,1", "1,8", "1,1"})
    void earnedCreditSurvivesRollback(int stream, int conn) throws Exception {
        start(stream * W, conn * W, false);
        var r = begin().rcv;
        sessionWindow(Math.max(2L, conn) * W);
        assertEquals(Math.max(2L, stream) * W, r.window());
        halves(8);
        feed(1, W / 2, 50);
        long earned = s.conn.maxDataValue(), streamEarned = r.readOff() + r.window();
        if (conn == 1 && stream != 1) assertTrue(earned > s.conn.advertised());
        if (stream == 1) assertTrue(streamEarned > r.adv());
        publish();
        if (conn == 1 && stream != 1) assertTrue(s.conn.advertised() >= earned);
        if (stream == 1) assertTrue(r.adv() >= streamEarned);
        if (conn == 8) {
            var st = s.streams.lookup(1, true);
            StreamRecv.forceMaxStreamData(st);
            s.ctl.stream(st, ControlQueue.MAX_STREAM_DATA);
            var expected = ByteBuffer.allocate(32);
            FrameEncoder.maxStreamData(expected, 1, r.adv());
            assertEquals(expected.flip(), ByteBuffer.wrap(BatchFixture.flat(publish())));
        }
        halves(10);
        sessionWindow(conn * (long) W);
        assertEquals(stream * (long) W, r.window());
    }

    @ParameterizedTest @ValueSource(ints = {1, 8})
    void lateApprovalCannotSpendALargerDelta(int stream) throws Exception {
        start(stream * W, W, true);
        if (stream == 8) s.tuner.carrierMinRtt(10 * MILLISECOND);
        begin();
        s.tuner.applyProposal(proposal(), true);
        publish();
        sessionWindow(2 * W);
        if (stream == 8) rounds(1, 1, 3 * W / 4, 10);
        else rounds(1, 1, W, 100);
        long target = s.tuner.proposal();
        if (stream == 8) assertEquals(3 * W, target);
        else assertEquals(-1, target);
        halves(12);
        sessionWindow(W);
        if (target > 0) s.tuner.applyProposal(target, true);
        sessionWindow(W);
    }

    @ParameterizedTest @ValueSource(ints = {0, W / 2})
    void memoryReliefCannotReviveAnExpiredTrial(int room) throws Exception {
        start(8 * W, W, true);
        begin();
        long target = proposal();
        boolean[] wake = {false};
        s.onReceiveRoom(() -> wake[0] = true);
        budget.limit(budget.used() + (65535L + room) * ConnFlow.RECEIVE_COST + 1
                + ReceiveLayout.STREAM_CHARGE + SendBacking.PREAMBLE_CHARGE);
        s.tuner.applyProposal(target, true);
        sessionWindow(W);
        publish();
        halves(10);
        sessionWindow(W);
        budget.limit(LIMIT);
        s.receiveRoom();
        publish();
        sessionWindow(W);
        assertFalse(wake[0]);
    }

    @ParameterizedTest @ValueSource(booleans = {true, false})
    void rejectedGrowthDoesNotRepeatOrLeaveUnbackedCredit(boolean reserved) throws Exception {
        start(W, W, true, reserved, 0);
        var r = begin().rcv;
        for (int i = 0; i < 5; i++) {
            long target = s.tuner.proposal();
            if (i == 0) assertEquals(2 * W, target);
            if (target > 0) s.tuner.applyProposal(target, false);
            sessionWindow(W);
            assertEquals(W, r.window());
            for (int j = 0; j < 3; j++) {
                publish();
                assertEquals(-1, s.tuner.proposal());
            }
            rounds(1, 1, W / 4, 25);
        }
    }

    @Test void firstCarrierMinimumInvalidatesPendingTrial() throws Exception {
        start(8 * W, W, true);
        begin();
        long target = proposal();
        s.tuner.carrierMinRtt(100 * MILLISECOND);
        s.tuner.applyProposal(target, true);
        sessionWindow(W);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void streamOwnsPendingSessionTrial(boolean stop) throws Exception {
        start(W, W, true);
        rounds(1, 2, W, 100);
        var st = feed(1, W, 100);
        // Only the stream has enough evidence to request a trial.
        s.conn.tuner().delivery.reset();
        publish();
        long target = proposal();
        if (stop) s.recv.stop(st, 0);
        s.tuner.applyProposal(target, true);
        sessionWindow(stop ? W : 2 * W);
        assertEquals(!stop, s.conn.tuner().delivery.validating());
    }

    @Test void failedStreamTrialCannotRaiseSessionLater() throws Exception {
        start(W, 2 * W, true);
        var r = begin().rcv;
        assertEquals(2 * W, r.window());
        halves(12);
        assertEquals(W, r.window());
        assertEquals(-1, s.tuner.proposal());
        sessionWindow(2 * W);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void finishedScopeCannotUseQueuedCredit(boolean stop) throws Exception {
        start(W, 2 * W, false);
        rounds(1, 2, W, 100);
        var st = feed(1, W, 100);
        assertTrue(ControlQueue.has(st, ControlQueue.MAX_STREAM_DATA));
        long limit = st.rcv.adv();
        if (stop) s.recv.stop(st, 0);
        else input(1, st.rcv.highest(), 0, true);
        publish();
        assertEquals(limit, st.rcv.adv());
        assertEquals(W, st.rcv.window());
        assertNull(st.rcv.tune());
        sessionWindow(2 * W);
    }

    @Test void streamTrialsDoNotAccumulateAcrossStreams() throws Exception {
        start(W, W, false);
        for (long id = 1; id <= 13; id += 4) {
            rounds(id, 3, W, 100);
            rounds(id, 15, W / 2, 50);
            assertEquals(W, s.streams.lookup(id, true).rcv.window());
            sessionWindow(W);
        }
    }

    @Test void simultaneousTrialsUseOneSessionStep() throws Exception {
        start(W, 2 * W, false);
        for (int i = 0; i < 20; i++) {
            int n = i < 3 ? W : W / 2;
            for (long id : new long[] {1, 5}) feed(id, n, i < 3 ? 50 : 25);
            publish();
            if (i == 2 || i == 19) {
                long expected = i == 2 ? 2 * W : W;
                for (long id : new long[] {1, 5}) assertEquals(expected, s.streams.lookup(id, true).rcv.window());
                sessionWindow(2 * expected);
            }
        }
    }

    @Test void pathChangeBetweenReleaseAndOutput() throws Exception {
        start(W, 8 * W, false);
        s.tuner.carrierMinRtt(MILLISECOND);
        var r = begin().rcv;
        assertEquals(2 * W, r.window());
        feed(1, W / 2, 50);
        s.tuner.carrierMinRtt(2 * MILLISECOND);
        publish();
        assertFalse(r.tune().delivery.validating());
        assertTrue(r.adv() <= r.readOff() + r.window());
        halves(3);
        assertEquals(W, r.window());
    }

    private void resume() {
        s.mp().resume.suspend(null);
        s.mp().resume.checkResumed();
        assertEquals(SessionState.ACTIVE, s.state());
    }

    @ParameterizedTest @CsvSource({"1,8", "8,1"})
    void resumeRollsBackBothScopes(int stream, int conn) throws Exception {
        multipath(stream * W, conn * W);
        var r = begin().rcv;
        assertEquals(2 * W, Math.min(r.window(), s.conn.window()));
        resume();
        halves(20);
        sessionWindow(conn * (long) W);
        assertEquals(stream * (long) W, r.window());
    }

    @Test void repeatedResumptionDoesNotRatchetUpTheWindow() throws Exception {
        multipath(8 * W, W);
        for (int cycle = 0; cycle < 3; cycle++) {
            for (int i = 0; i < 3; i++) {
                while (s.conn.received() < s.conn.advertised())
                    feed(1, (int) Math.min(W, s.conn.advertised() - s.conn.received()), 100);
                publish();
            }
            if (cycle == 0) sessionWindow(2 * W);
            assertTrue(s.conn.window() <= 2 * W);
            resume();
        }
    }

    @Test void gapOnlyRttExpiresWithoutAnArrivalInterval() throws Exception {
        multipath(4 * W, 4 * W);
        var slow = HeldFixture.addBidi(s, 2);
        var fast = s.pipes.get(0);
        Poke.set(slow.mp().tier, "recvPrio", 2L);
        s.pipes.carrierMinimum(2, 100 * MILLISECOND);
        s.pipes.carrierMinimum(0, MILLISECOND);
        Poke.set(s.rx, "rxPipe", slow);
        var r = input(1, 0, 1, false).rcv;
        s.setNow(MILLISECOND);
        Poke.set(s.rx, "rxPipe", fast);
        input(1, 2, W, false);
        Poke.set(slow.mp().tier, "recvPrio", 3L);
        Poke.set(s.rx, "rxPipe", slow);
        input(1, 1, 1, false);
        for (var scope : new Tuner[] {r.tune(), s.conn.tuner()}) {
            assertEquals(100 * MILLISECOND, scope.maxRttSeen());
            assertEquals(false, Poke.get(scope.delivery, "open"));
        }
        s.setNow(Time.SECOND);
        input(1, 1, 1, false);
        s.setNow(Time.SECOND + MILLISECOND);
        Poke.set(s.rx, "rxPipe", fast);
        input(1, W + 2, W, false);
        assertEquals(MILLISECOND, r.tune().maxRttSeen());
        assertEquals(MILLISECOND, s.conn.tuner().maxRttSeen());
    }

    private void drainByte(Stream other) throws Exception {
        assertEquals(1, s.conn.buffered());
        assertEquals(1, s.recv.read(other, sink.clear()).n());
        assertEquals(42, sink.get(0));
        assertEquals(0, s.conn.buffered());
    }

    @Test void paidUnreadByteDoesNotPinTrialBacking() throws Exception {
        start(8 * W, W, false);
        var other = input(5, 0, 1, false);
        rounds(1, 1, W - 1, 100);
        long base = budget.used();
        rounds(1, 2, W, 100);
        sessionWindow(2 * W);
        halves(99);
        sessionWindow(W);
        // The busy stream starts its own tuner after the first session window.
        assertEquals(base + Tuner.CHARGE, budget.used());
        drainByte(other);
        long view = ReceiveLayout.VIEW_ROOT + ReceiveLayout.VIEW_PIECE + 1;
        assertEquals(base + Tuner.CHARGE - ConnFlow.RECEIVE_COST - view, budget.used());
    }

    @ParameterizedTest @ValueSource(booleans = {true, false})
    void pressurePreservesAdvertisedPositionsAndReclaimsUnusedBacking(boolean unread) throws Exception {
        start(8 * LARGE, LARGE, false);
        var other = unread ? input(5, 0, 1, false) : null;
        for (int i = 0; i < 3; i++) {
            long left = i == 0 ? LARGE - s.conn.buffered() : LARGE;
            while (left > 0) {
                int n = (int) Math.min(W, left);
                feed(1, n, 0);
                left -= n;
            }
            publish();
            s.setNow(s.now() + 100 * MILLISECOND);
        }
        sessionWindow(2 * LARGE);
        long peak = budget.used();
        if (unread) rounds(1, 1536, W, 1);
        long limit = s.conn.advertised();
        budget.limit(peak);
        s.setNow(s.now());
        s.receiveRoom();
        assertEquals(!unread, budget.pressure());
        assertEquals(limit, s.conn.advertised());
        assertTrue(s.conn.fundedWindow() + s.conn.received() >= limit);
        if (!unread) budget.limit(LIMIT);
        rounds(1, unread ? 256 : 512, W, 1);
        sessionWindow(LARGE);
        assertFalse(budget.pressure());
        if (other != null) drainByte(other);
    }

    @Test void localWindowTotalTracksGrowthRollbackAndDiscard() throws Exception {
        start(W, 8 * W, false);
        var st = s.streams.openStream(true);
        if (!st.idSet) s.streams.allocId(st);
        st.opened = true;
        assertEquals((long) W, Poke.get(s.streams, "localWindowLow"));
        rounds(st.id, 3, W, 100);
        assertEquals(2L * W, Poke.get(s.streams, "localWindowLow"));
        rounds(st.id, 8, W / 2, 50);
        feed(st.id, W / 2, 50);
        long earned = st.rcv.readOff() + st.rcv.window();
        publish();
        assertTrue(st.rcv.adv() >= earned);
        rounds(st.id, 3, W / 2, 50);
        assertEquals((long) W, Poke.get(s.streams, "localWindowLow"));
        Poke.set(st.rcv, "state", Stream.RECV_DATA_READ);
        Poke.set(st.snd, "state", Stream.SEND_DATA_RECVD);
        s.streams.maybeDiscard(st);
        assertEquals(0L, Poke.get(s.streams, "localWindowLow"));
        assertEquals(0L, Poke.get(s.streams, "localWindowHigh"));
    }

    @Test void oneByteTrialCompletesAtTheCap() throws Exception {
        start(W, 8 * W, false, true, W + 1);
        var r = begin().rcv;
        assertEquals(W + 1, r.window());
        rounds(1, 1024, W / 4, 25);
        assertEquals(W, r.window());
        var d = r.tune().delivery;
        assertFalse(d.validating());
        assertEquals(false, Poke.get(d, "settling"));
        assertEquals(false, Poke.get(d, "paused"));
    }
}
