package io.zmux.internal.core;

import static io.zmux.internal.core.Time.MILLISECOND;
import static io.zmux.internal.core.Time.SECOND;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TunerStaleRttTest {
    @ParameterizedTest
    @CsvSource({"200,5000000", "400,10000000", "600,75000000", "5000,62500000",
            "5000,6250000000", "1,100000000", "100,5000000000"})
    void blockedBurstsRecoverEvenWhenTheCarrierMinimumIsStale(long ms, long bdp) {
        var session = new Session(CoreConfig.defaults(), 0);
        try {
            var conn = session.conn;
            var stream = new Stream(true, true);
            StreamRecv.initWindow(stream, conn.window());
            session.tuner.carrierMinRtt(600 * Time.MICROSECOND);
            sample(session, stream, conn.window(), 0);
            for (int i = 1; i <= 40 && conn.window() < bdp; i++) {
                session.tuner.connUpdate();
                conn.maxDataSent(conn.maxDataValue());
                long at = i * ms * MILLISECOND;
                sample(session, stream, 1, at);
                sample(session, stream, conn.advertised() - conn.received(), at);
            }
            assertTrue(conn.window() >= bdp, "window " + conn.window() + " below BDP " + bdp);
            StreamRecv.stopTuning(stream);
        } finally { session.finishClose(); }
    }

    private static void sample(Session s, Stream st, long n, long at) {
        long before = s.conn.received();
        assertTrue(s.conn.received(n));
        s.tuner.data(st, before, before + n, before, n, at);
        s.conn.retire(n, 0);
        s.conn.releaseUnbuffered(n);
    }

    @Test void outOfOrderDataKeepsBothRatesBounded() {
        var cfg = CoreConfig.builder();
        cfg.local().initialMaxData = 1024;
        var s = new Session(cfg.build(), 0);
        var st = new Stream(true, true);
        StreamRecv.initWindow(st, 1024);
        try {
            s.tuner.loopRtt(100 * MILLISECOND, 0);
            long at = 0;
            for (int end : new int[] {1, 64, 32, 96}) {
                long before = s.conn.received();
                long high = Math.max(before, end * 1024L);
                s.conn.maxDataSent(high);
                assertTrue(s.conn.received(high - before));
                s.tuner.data(st, before, high, before, 1, at);
                at += 150 * MILLISECOND;
            }
            assertTrue(st.rcv.tune().maxRate() <= 1 << 20);
            assertTrue(s.conn.tuner().maxRate() <= 1 << 20);
            s.tuner.streamUpdate(st);
            s.tuner.connUpdate();
            assertTrue(st.rcv.window() <= 1 << 20);
            assertTrue(s.conn.window() <= 1 << 20);
        } finally {
            StreamRecv.stopTuning(st);
            s.finishClose();
        }
    }

    @Test void trialApprovalExpiresAfterAnUnblockedWindow() {
        var s = new Session(CoreConfig.builder().windowPredicate(true).build(), 0);
        var st = new Stream(true, true);
        long w = s.conn.window();
        StreamRecv.initWindow(st, w);
        try {
            for (int i = 0; i < 3; i++) {
                sample(s, st, w, i * SECOND);
                if (i < 2) s.conn.maxDataSent(s.conn.maxDataValue() + i * w);
            }
            s.tuner.connUpdate();
            assertEquals(2 * w, s.tuner.proposal());
            // The open measurement has no exhausted limit when this window completes.
            sample(s, st, w, 3 * SECOND);
            s.tuner.applyProposal(2 * w, true);
            assertEquals(w, s.conn.window());
        } finally {
            StreamRecv.stopTuning(st);
            s.finishClose();
        }
    }

    @Test void delayedApprovalCannotCrossAReplacementEvenAtTheSameTickAndSize() {
        var session = new Session(CoreConfig.builder().windowPredicate(true).build(), 0);
        try {
            var tuner = session.tuner;
            long start = session.conn.window(), growth = 2 * start;
            tuner.carrierMinRtt(MILLISECOND);
            tuner.growConn(growth, null);
            assertEquals(growth, tuner.proposal());
            tuner.carrierMinRtt(2 * MILLISECOND);
            tuner.growConn(growth, null);
            tuner.applyProposal(growth, true);
            assertEquals(start, session.conn.window());
            assertEquals(growth, tuner.proposal());
            assertEquals(start, tuner.increase(growth));
            tuner.applyProposal(growth, true);
            assertEquals(growth, session.conn.window());
            assertEquals(-1, tuner.proposal());
        } finally { session.finishClose(); }
    }

    @Test void enteringAndLeavingPressureExpiresAnOutstandingApproval() {
        var budget = new MemoryBudget(32L << 20, null);
        var session = new Session(CoreConfig.builder().budget(budget).windowPredicate(true).build(), 0);
        try {
            long window = session.conn.window();
            session.tuner.growConn(window + 80, null);
            long pending = session.tuner.proposal();
            long slack = budget.limit() - budget.used();
            assertTrue(budget.tryCharge(slack));
            budget.release(slack);
            session.tuner.applyProposal(pending, true);
            assertEquals(window, session.conn.window());
        } finally { session.finishClose(); }
    }

    @Test void approvalAndMemoryWaitExcludeTheFirstLargerGrant() {
        var budget = new MemoryBudget(32L << 20, null);
        var s = new Session(CoreConfig.builder().budget(budget).windowPredicate(true).build(), 0);
        try {
            long w = s.conn.window();
            assertTrue(s.conn.received(w));
            var d = s.conn.tunerIfDue(s.tuner).delivery;
            boolean[] notified = {false};
            s.onReceiveRoom(() -> notified[0] = true);
            d.data(0, 1, 1, w);
            for (int i = 1; i <= 2; i++) {
                d.outOfCredit(i * w);
                d.data(i * 100L * MILLISECOND, i * w + 1, w, w);
            }
            s.tuner.growConn(2 * w, s.conn.tuner());
            assertEquals(2 * w, s.tuner.proposal());
            long charge = budget.limit() - budget.used() - w;
            assertTrue(budget.tryCharge(charge));
            s.setNow(500 * MILLISECOND);
            s.tuner.applyProposal(2 * w, true);
            assertEquals(w, s.conn.window());
            assertFalse(d.validating());
            budget.release(charge);
            assertTrue(notified[0]);
            s.receiveRoom();
            assertEquals(2 * w, s.conn.window());
            assertTrue(d.validating());
            d.data(540 * MILLISECOND, w, w, 2 * w);
            s.conn.maxDataSent(3 * w);
            d.data(550 * MILLISECOND, 3 * w, 2 * w, 2 * w);
            d.data(600 * MILLISECOND, 3 * w + 1, 1, 2 * w);
            d.data(700 * MILLISECOND, 5 * w + 1, 2 * w, 2 * w);
            assertFalse(d.validating());
            assertEquals(20d * w, d.last());
        } finally { s.finishClose(); }
    }

    @Test void aStalledSenderKeepsItsWindow() {
        var t = new Tuner();
        long w = 8 << 20, n = 10 << 20;
        Tuner.Span interval = ignored -> 10 * MILLISECOND;
        t.data(0, 1, 1, -1, 0, w, interval);
        t.data(1, n, n - 1, -1, 100 * MILLISECOND, w, interval);
        for (int i = 1; i <= 2; i++) {
            t.delivery.outOfCredit(i * n);
            t.data(i * n, (i + 1) * n, n, -1, 100 * MILLISECOND + i * 30L * SECOND, w, interval);
        }
        assertEquals(0, t.maxRate());
        assertFalse(t.delivery.ready(40 * MILLISECOND));
    }

    @Test void gapsAndDuplicatesCannotAdvanceEitherRate() {
        var t = new Tuner();
        Tuner.Span interval = ignored -> MILLISECOND;
        t.data(0, 40, 16, 10, 0, 64, interval);
        t.delivery.outOfCredit(40);
        t.data(40, 40, 8, 50, 3 * MILLISECOND, 64, interval);
        t.data(40, 40, 0, 70, 3 * MILLISECOND, 64, interval);
        t.data(40, 41, 1, 80, MILLISECOND, 64, interval);
        assertEquals(50, t.maxRttSeen());
        assertEquals(0, t.maxRate());
        t.data(40, 41, 1, 10, 3 * MILLISECOND, 64, interval);
        assertEquals(1e9 / (3 * MILLISECOND), t.maxRate());
        t.data(41, 103, 62, 10, 4 * MILLISECOND, 64, interval);
        assertEquals(0, t.delivery.last());
        t.data(103, 104, 1, 12, 8 * MILLISECOND, 64, interval);
        assertEquals(12, t.maxRttSeen());
        assertEquals(0, t.maxRate());
        assertEquals(8000, t.delivery.last());
        assertEquals(251, ConnFlow.updateThreshold(1001));
    }

    @Test
    void oldBlockedReportsCountButOnlyTheCurrentLimitMakesCreditDue() throws Exception {
        checkBlocked(true, 0);
        checkBlocked(false, 0);
        checkBlocked(true, 1);
    }

    private static void checkBlocked(boolean early, long gap) throws Exception {
        Session s = new Session(CoreConfig.builder().role(CoreConfig.Role.RESPONDER).build(), 0);
        try {
            Stream st = s.streams().lookup(0, true);
            long limit = s.conn.advertised();
            StreamRecv.initWindow(st, limit);
            assertTrue(s.conn.received(limit / 4));
            s.tuner.data(st, 0, limit / 4, 0, limit / 4, 0);
            // One byte of credit in each scope is below the regular update threshold.
            s.conn.releaseUnbuffered(1);
            StreamRecv.changeWindow(st, limit + 1);
            Frame blocked = new Frame();
            blocked.streamId = st.id;
            blocked.value = limit - gap;
            if (early) {
                s.recv.onDataBlocked(blocked);
                s.conn.onDataBlocked(blocked.value);
            }
            boolean waiting = early && gap == 0;
            assertEquals(waiting, ControlQueue.has(st, ControlQueue.MAX_STREAM_DATA));
            assertEquals(waiting, s.ctl.maxData());
            RecordWriter writer = new RecordWriter();
            writer.init(new Batch(), Framing.BYTES, 65535, Session.DEFAULT_BATCH);
            assertTrue(s.recv.writeMaxStreamData(writer, st, s.path()));
            s.conn.maxDataSent(limit + 1);
            writer.firstWrite().dispatched(0);
            if (!early) {
                // Both updates are in flight. Only repeats cost a no-effect token.
                for (FrameKind kind : new FrameKind[] {FrameKind.STREAM_DATA_BLOCKED, FrameKind.DATA_BLOCKED}) {
                    blocked.kind = kind;
                    long before = s.keepAlive().budgetTokens();
                    blocked.value = 0;
                    s.dispatch(null, blocked, null);
                    assertEquals(before, s.keepAlive().budgetTokens());
                    s.dispatch(null, blocked, null);
                    assertEquals(before - 1, s.keepAlive().budgetTokens());
                    blocked.value = limit;
                    s.dispatch(null, blocked, null);
                    assertEquals(before - 1, s.keepAlive().budgetTokens());
                    for (long repeat : new long[] {limit, limit - 1, limit}) {
                        long tokens = s.keepAlive().budgetTokens();
                        blocked.value = repeat;
                        s.dispatch(null, blocked, null);
                        assertEquals(tokens - 1, s.keepAlive().budgetTokens());
                    }
                }
            }
            assertTrue(st.rcv.tune().delivery.blocked());
            assertTrue(s.conn.tuner().delivery.blocked());
        } finally { s.finishClose(); }
    }
}
