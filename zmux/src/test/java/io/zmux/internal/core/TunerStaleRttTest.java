package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameKind;
import org.junit.jupiter.api.Test;

class TunerStaleRttTest {
    @Test void blockedBurstsRecoverEvenWhenTheCarrierMinimumIsStale() {
        checkRecovery(600 * Time.MILLISECOND, 75_000_000L); // 1 Gbit/s
        checkRecovery(5 * Time.SECOND, 62_500_000L); // 100 Mbit/s
        checkRecovery(5 * Time.SECOND, 6_250_000_000L); // 10 Gbit/s
        checkRecovery(Time.MILLISECOND, 100_000_000L); // 800 Gbit/s
        checkRecovery(100 * Time.MILLISECOND, 5_000_000_000L); // 400 Gbit/s
    }

    private static void checkRecovery(long rtt, long bdp) {
        var t = new Tuner();
        long stale = 600 * Time.MICROSECOND;
        Tuner.Span interval = ignored -> Tuner.RATE_FLOOR;
        long window = 1L << 20;
        long off = window;
        long now = 0;
        t.data(0, off, window, -1, now, window, null, interval);
        // A whole window arrives at a single clock tick after waiting for credit.
        for (int i = 0; i < 20 && window < bdp; i++) {
            t.sent(off, off, 0, now);
            now += rtt;
            t.data(off, off + window, window, -1, now, window, null, interval);
            off += window;
            long next = WindowTuner.growthStep(t.proposal(window, stale), window);
            if (next > window) t.grew(next, off, true, now);
            window = next;
        }
        assertTrue(window >= bdp, "window " + window + " below BDP " + bdp);
    }

    @Test void delayedApprovalCannotCrossAReplacementEvenAtTheSameTickAndSize() {
        var session = new Session(CoreConfig.builder().windowPredicate(true).build(), 0);
        try {
            var tuner = session.tuner;
            long start = session.conn.window(), growth = start + 100;
            tuner.growConn(growth);
            assertEquals(growth, tuner.proposal());
            tuner.loopRtt(1, 0);
            tuner.pathChanged();
            assertEquals(-1, tuner.reportedMinimum());
            tuner.growConn(growth);
            tuner.applyProposal(growth, true);
            assertEquals(start, session.conn.window());
            assertEquals(growth, tuner.proposal());
            tuner.applyProposal(growth, true);
            assertEquals(growth, session.conn.window());
        } finally { session.finishClose(); }
    }

    @Test void enteringAndLeavingPressureExpiresAnOutstandingApproval() {
        var budget = new io.zmux.internal.memory.MemoryBudget(32L << 20, null);
        var session = new Session(CoreConfig.builder().budget(budget).windowPredicate(true).build(), 0);
        try {
            long window = session.conn.window();
            session.tuner.growConn(window + 80);
            long pending = session.tuner.proposal();
            long slack = budget.limit() - budget.used();
            assertTrue(budget.tryCharge(slack));
            budget.release(slack);
            session.tuner.applyProposal(pending, true);
            assertEquals(window, session.conn.window());
        } finally { session.finishClose(); }
    }

    @Test void aParkedUpdateStartsAtHandoffAndAReplacedPathRetiresOldObservations() {
        var session = new Session(CoreConfig.builder().windowPredicate(true).build(), 0);
        try {
            long window = session.conn.advertised();
            assertTrue(session.conn.received(window));
            Tuner scope = session.conn.tunerIfDue(session.tuner);
            RecordWriter writer = new RecordWriter();
            session.conn.maxDataSent(window + 1, writer);
            writer.firstWrite().dispatched(700);
            scope.arrived(window + 1, 900, null, t -> Time.MILLISECOND);
            assertEquals(200, scope.minLoopSeen());
            session.tuner.growConn(window + 100);
            long pending = session.tuner.proposal();
            scope.sent(window + 1, window + 1, 0, 900);
            scope.arrived(window + 2, 900, null, t -> Time.MILLISECOND);
            session.tuner.applyProposal(pending, true);
            assertEquals(window, session.conn.window());
            session.tuner.pathChanged();
            assertEquals(-1, scope.minLoopSeen());
            assertEquals(0, scope.intervals());
        } finally { session.finishClose(); }
    }

    @Test void emptyIntervalsExpireWithoutAClockTaskUnlessCreditIsOutstanding() {
        Tuner scope = new Tuner();
        Tuner.Span span = t -> Time.MILLISECOND;
        long ms = Time.MILLISECOND;
        scope.data(0, 16, 16, 14, 0, 32, null, span);
        scope.data(16, 32, 16, 9, ms, 32, null, span);
        assertEquals(14, scope.maxRttSeen());
        scope.sent(32, 32, 0, ms);
        scope.expire(6 * ms, span);
        assertEquals(14, scope.maxRttSeen());
        scope.data(32, 33, 1, 8, 6 * ms, 32, null, span);
        assertEquals(5 * ms, scope.minLoopSeen());
        scope.expire(10 * ms, span);
        assertEquals(-1, scope.minLoopSeen());
        assertEquals(-1, scope.maxRttSeen());
        assertEquals(0, scope.intervals());
    }

    @Test
    void unblockedWindowTargetIsIndependentOfFrameBoundaries() {
        long base = 4 * Time.MICROSECOND;
        long budget = CoreConfig.DEFAULT_LATENCY_BUDGET;
        long sent = Time.MILLISECOND;
        long arrival = sent + budget;
        Tuner.Span span = t -> Math.max(Tuner.RATE_FLOOR, Math.max(base, t.minLoopSeen()));
        for (boolean split : new boolean[] {false, true}) {
            Tuner t = new Tuner();
            Tuner.MinFilter loopMin = new Tuner.MinFilter();
            t.arrived(0, 0, loopMin, span);
            t.arrived(5_000_000, sent, loopMin, span); // 5 GB/s, 500 kB of old credit unused
            t.sent(5_500_000, 5_000_000, 0, sent);
            if (split) t.arrived(5_500_000, arrival, loopMin, span);
            t.arrived(5_500_001, arrival, loopMin, span);
            long rtt = Math.max(base, t.minLoopSeen());
            assertEquals(500_000, (long) (t.maxRate() * Math.max(budget, Tuner.K * rtt) / 1e9));
            assertEquals(-1, t.minLoopSeen());
            assertFalse(loopMin.has());
        }
    }

    @Test
    void onlyAMatchingBlockKnownAtSendTimeQualifiesBothScopes() throws Exception {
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
            StreamRecv.growWindow(st, limit + 1);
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
            assertTrue(s.recv.writeMaxStreamData(writer, st, s.path(), 0));
            s.conn.maxDataSent(limit + 1, writer);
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
            long delay = 5 * Time.MILLISECOND;
            assertTrue(s.conn.received(limit + 1 - s.conn.received()));
            s.tuner.data(st, limit / 4, limit + 1, limit / 4, limit + 1 - limit / 4, delay);
            long expected = waiting ? delay : -1;
            assertEquals(expected, st.rcv.tune().minLoopSeen());
            assertEquals(expected, s.conn.tuner().minLoopSeen());
        } finally {
            s.finishClose();
        }
    }

    @Test
    void aSameTickObservationExpiresWithItsRateInterval() {
        Tuner tuner = new Tuner();
        Tuner.Span span = t -> 10 * Time.MILLISECOND;
        long now = 2 * Time.MILLISECOND;
        assertEquals(-1, tuner.minLoopSeen());
        tuner.sent(10, 10, 0, 0);
        tuner.arrived(11, now, null, span);
        assertEquals(now, tuner.minLoopSeen());
        tuner.sent(20, 20, 0, now);
        tuner.arrived(21, now, null, span);
        assertEquals(0, tuner.minLoopSeen());

        for (int i = 1; i <= 4; i++) {
            now += 10 * Time.MILLISECOND;
            tuner.arrived(21 + i, now, null, span);
            assertEquals(i == 4 ? -1 : 0, tuner.minLoopSeen());
        }
        tuner.sent(30, 30, 0, now);
        tuner.arrived(31, now + 2 * Time.MILLISECOND, null, span);
        assertEquals(2 * Time.MILLISECOND, tuner.minLoopSeen());
    }

    @Test
    void aBackwardClockReadingConsumesThePendingSampleWithoutUpdatingEitherFilter() {
        Tuner tuner = new Tuner();
        Tuner.MinFilter loopMin = new Tuner.MinFilter();
        Tuner.Span span = t -> Time.MILLISECOND;
        tuner.sent(1, 1, 0, 1000);
        tuner.arrived(2, 900, loopMin, span);
        tuner.arrived(3, 1200, loopMin, span);
        assertEquals(-1, tuner.minLoopSeen());
        assertFalse(loopMin.has());

        tuner.sent(3, 3, 0, 1200);
        tuner.arrived(4, 1700, loopMin, span);
        tuner.sent(4, 4, 0, 2500);
        tuner.arrived(5, 2000, loopMin, span);
        assertEquals(500, tuner.minLoopSeen());
        assertEquals(500, loopMin.value());
    }

    @Test void gapsDoNotCrossLimitsAndTrialsAreConsumedOnce() {
        var t = new Tuner();
        Tuner.Span span = ignored -> Time.MILLISECOND;
        long ms = Time.MILLISECOND;
        t.data(0, 500, 500, 1, 0, 1000, null, span);
        t.data(500, 1000, 500, 1, ms, 1000, null, span);
        t.sent(1000, 1000, 0, ms);
        t.data(1000, 1000, 1, 9, 2 * ms, 1000, null, span);
        assertEquals(9, t.maxRttSeen());
        assertEquals(-1, t.minLoopSeen());
        t.data(1000, 1000, 0, 19, 3 * ms, 1000, null, span);
        t.data(1000, 1001, 1, 29, ms, 1000, null, span);
        assertEquals(9, t.maxRttSeen());
        t.data(1000, 1001, 1, 1, 5 * ms, 1000, null, span);
        assertEquals(2, t.intervals());
        assertEquals(4 * ms, t.minLoopSeen());
        assertEquals(8000, t.proposal(1000, 1));
        assertEquals(1000, t.proposal(1000, 1));
        t.grew(2000, 1001, true, 5 * ms);
        assertEquals(-1, t.minLoopSeen());
        assertEquals(251, ConnFlow.updateThreshold(1001));
    }
}
