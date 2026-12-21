package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.DatagramCopyPolicy;
import io.zmux.DatagramSendOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The send queue's eviction order, CoDel clock, per-reason drop counts and copy degradation counts. */
@Timeout(30)
class DatagramSendQueueTest {
    private static Session session(CoreConfig.Builder b, int pipes) {
        var session = PipeTargetTest.session(b.datagrams(true).probation(0));
        for (int i = 0; i < pipes; i++) PipeTargetTest.appendOut(session, true, Attach.OUT_ACTIVE, Attach.IN_NONE);
        session.setWritable(0, 0, false, 0);
        session.datagrams().peer(65535, 65535, true);
        return session;
    }

    private static RecordWriter writer() {
        var w = new RecordWriter();
        w.init(new Batch(), Framing.BYTES, 65535, Session.DEFAULT_BATCH);
        return w;
    }

    private static Pipe pipe(Session s, int index) {
        return s.pipes().all().stream().filter(p -> p.id != 0).skip(index).findFirst().orElseThrow();
    }

    private static DatagramSendOptions duplicate(int n) {
        return DatagramSendOptions.builder().copies(new DatagramSendOptions.Copies.Duplicate(n)).distinct(false).build();
    }

    private static final DatagramSendOptions SINGLE = DatagramSendOptions.INHERIT;

    /** A stream over its own bound evicts its own packet; the session's other flows keep theirs. */
    @Test void aStreamMakesItsOwnRoomBeforeTheSessionEvicts() throws Exception {
        var s = new Session(CoreConfig.builder().datagrams(true).datagramSendQueue(2).datagramStreamQueue(1).build(), 0);
        Stream st = s.streams().openStream(true); // before the peer's stream credit matters
        var dg = s.datagrams();
        dg.peer(65535, 65535, true);
        dg.enqueueSingle(null, 0, new byte[1], Time.NEVER, SINGLE, null); // the session's oldest
        dg.enqueueSingle(st, 0, new byte[1], Time.NEVER, SINGLE, null);
        dg.enqueueSingle(st, 0, new byte[1], Time.NEVER, SINGLE, null);
        assertEquals(1, s.stats().datagramSendDrops(CoreException.DatagramDrop.QUEUE_OVERFLOW), "only the stream's own packet");
        assertEquals(2, dg.sendSnapshot().queued());
    }

    /** Session datagrams are bound by the session limits only, a group of them as well: no per-stream bound applies. */
    @Test void aSessionGroupIsNotBoundPerStream() throws Exception {
        var s = new Session(CoreConfig.builder().datagrams(true).datagramSendQueue(4).datagramStreamQueue(1).build(), 0);
        var dg = s.datagrams();
        dg.peer(65535, 65535, true);
        dg.enqueueSingle(null, 0, new byte[1], Time.NEVER, SINGLE, null);
        assertTrue(dg.sendFits(null, 2, 2, true));
        assertFalse(dg.sendFits(null, 4, 4, true), "the session's send_queue still bounds it");
    }

    /** Sojourn runs from queue admission, not submission, and excludes a deliberate shaping hold. */
    @Test void codelMeasuresFromAdmissionWithoutTheShapingHold() throws Exception {
        var s = session(CoreConfig.builder().datagramQueueDelay(50 * Time.MILLISECOND), 1);
        var dg = s.datagrams();
        long t = 10 * Time.SECOND;
        s.setNow(t);
        for (int i = 0; i < 4; i++) dg.enqueueSingle(null, 0, new byte[1], Time.NEVER, SINGLE, null); // submitted at 0
        @SuppressWarnings("unchecked")
        var sending = (java.util.Map<Stream, Datagrams.SendFlow>) Poke.get(Poke.get(dg, "queues"), "sending");
        for (var flow : sending.values()) for (var out : flow.queue) Poke.set(out.delay, "spent", Time.SECOND);
        for (long at : new long[] {1, 150, 300}) {
            s.setNow(t + at * Time.MILLISECOND);
            assertTrue(dg.write(writer(), pipe(s, 0), 7));
        }
        assertEquals(0, s.stats().datagramSendDrops(CoreException.DatagramDrop.CODEL));
        assertEquals(3, s.stats().datagramsSent());
    }

    /** A head whose sojourn stood above the target is a CoDel drop. */
    @Test void aCodelDropCountsUnderCodel() throws Exception {
        var s = session(CoreConfig.builder().datagramQueueDelay(50 * Time.MILLISECOND), 1);
        var dg = s.datagrams();
        for (int i = 0; i < 4; i++) dg.enqueueSingle(null, 0, new byte[1], Time.NEVER, SINGLE, null);
        for (long at : new long[] {100, 250}) {
            s.setNow(at * Time.MILLISECOND);
            assertTrue(dg.write(writer(), pipe(s, 0), 7));
        }
        assertEquals(1, s.stats().datagramSendDrops(CoreException.DatagramDrop.CODEL));
        assertEquals(1, s.stats().datagramsDroppedSend());
    }

    /** Every original dropped on the send side counts once in the total and once under its reason. */
    @Test void sendDropsCountUnderTheirReasonAndInTheTotal() throws Exception {
        var s = session(CoreConfig.builder(), 1);
        var dg = s.datagrams();
        dg.enqueueSingle(null, 0, new byte[1], 5, SINGLE, null);
        s.setNow(5);
        dg.expireSend(5);
        dg.reject(CoreException.DatagramDrop.DEADLINE);
        dg.reject(CoreException.DatagramDrop.QUEUE_OVERFLOW);
        var stats = s.stats();
        assertEquals(2, stats.datagramSendDrops(CoreException.DatagramDrop.DEADLINE), "a queue expiry and a refusal at the deadline");
        assertEquals(1, stats.datagramSendDrops(CoreException.DatagramDrop.QUEUE_OVERFLOW));
        assertEquals(3, stats.datagramsDroppedSend());
        long total = 0;
        for (var reason : CoreException.DatagramDrop.values()) total += stats.datagramSendDrops(reason);
        assertEquals(total, stats.datagramsDroppedSend());
    }

    /** A queued copy that expires before dispatch is one path degradation. */
    @Test void anExpiredQueuedCopyIsOnePathDegradation() throws Exception {
        var s = session(CoreConfig.builder().datagramCopyPolicy(new DatagramCopyPolicy(2, 100, false)), 2);
        var dg = s.datagrams();
        long deadline = 10 * Time.SECOND;
        dg.enqueueSingle(null, 0, new byte[1], deadline, duplicate(2), null);
        assertTrue(dg.write(writer(), pipe(s, 0), 7));
        assertTrue(dg.queued(), "the copy waits for the second pipe");
        s.setNow(deadline);
        dg.expireSend(deadline);
        assertFalse(dg.queued());
        assertEquals(1, s.stats().datagramCopyPathDropped());
        assertEquals(0, s.stats().datagramsDroppedSend(), "the original was sent");
    }

    /**
     * A queue filled by a copy waiting for dispatch: the copy leaving it, by dispatch, expiry or its path's retirement,
     * wakes a waiting sender, as an original leaving does.
     */
    @Test void aCopyLeavingAFullQueueWakesASender() throws Exception {
        for (int exit = 0; exit < 3; exit++) {
            var s = session(CoreConfig.builder().datagramSendQueue(1)
                    .datagramCopyPolicy(new DatagramCopyPolicy(2, 100, false)), 2);
            var dg = s.datagrams();
            long deadline = 10 * Time.SECOND;
            dg.enqueueSingle(null, 0, new byte[1], deadline, duplicate(2), null);
            assertTrue(dg.write(writer(), pipe(s, 0), 7));
            assertTrue(dg.queued(), "the copy waits for the second pipe");
            assertTrue(dg.sendQueueFull(), "the copy fills the queue");
            Waiter sender = new Waiter() { @Override public void wake() { } };
            dg.waitSend(sender);
            switch (exit) {
                case 0 -> assertTrue(dg.write(writer(), pipe(s, 1), 7));
                case 1 -> {
                    s.setNow(deadline);
                    dg.expireSend(deadline);
                }
                default -> dg.cancelPathCopies(pipe(s, 1));
            }
            assertFalse(dg.queued(), "exit " + exit);
            assertTrue(sender.queued, "exit " + exit + " woke the sender");
        }
    }

    /** An explicit Duplicate no second path can serve counts each missing copy; Adaptive asked for nothing definite. */
    @Test void anExplicitDuplicateOnOnePathIsAPathDegradation() throws Exception {
        var stats = new SessionStats();
        var dg = new Datagrams(CoreConfig.builder().datagrams(true)
                .datagramCopyPolicy(new DatagramCopyPolicy(3, 100, false)).build(), stats, new Outbox(), () -> 0L);
        dg.recordCap(() -> 65535);
        dg.channels(new Datagrams.Channels() { // one path: no redundancy
            @Override public Pipe datagramPipe() { return null; }
            @Override public Datagrams.ChannelUse of(Pipe pipe) { return Datagrams.ChannelUse.NONE; }
        });
        dg.peer(65535, 65535, true);
        Pipe only = pipe(session(CoreConfig.builder(), 1), 0);
        dg.enqueueSingle(null, 0, new byte[1], Time.NEVER, duplicate(3), null);
        assertTrue(dg.write(writer(), only, 7));
        assertEquals(2, stats.datagramCopyPathDropped());
        var adaptive = DatagramSendOptions.builder().copies(DatagramSendOptions.Copies.Adaptive.INSTANCE).distinct(false).build();
        dg.enqueueSingle(null, 0, new byte[1], Time.NEVER, adaptive, null);
        assertTrue(dg.write(writer(), only, 7));
        assertEquals(2, stats.datagramCopyPathDropped());
    }

    /** A packet larger than the byte bound is admitted only when nothing else holds send bytes. */
    @Test void anOversizedPacketIsAdmittedOnlyAlone() throws Exception {
        var s = session(CoreConfig.builder().datagramSendBytes(2000)
                .datagramCopyPolicy(new DatagramCopyPolicy(2, 100, false)), 2);
        var dg = s.datagrams();
        dg.enqueueSingle(null, 0, new byte[600], Time.NEVER, duplicate(2), null);
        assertTrue(dg.write(writer(), pipe(s, 0), 7)); // its copy waits, holding 600
        dg.enqueueSingle(null, 0, new byte[600], Time.NEVER, SINGLE, null);
        assertFalse(dg.sendFits(null, 1, 5000, false), "a copy still holds bytes");
        assertTrue(dg.sendFits(null, 1, 1400, false), "evicting the queued original makes room");
        assertFalse(dg.sendFits(null, 1, 1401, false));
    }

    /** A planned nonurgent Adaptive copy the budget no longer covers at dispatch is skipped uncounted. */
    @Test void aShortBudgetSkipsANonurgentAdaptiveCopyUncounted() throws Exception {
        for (boolean urgent : new boolean[] {false, true}) {
            var s = session(CoreConfig.builder(), 2);
            Pipe first = pipe(s, 0), second = pipe(s, 1);
            s.datagramIndependence(java.util.Set.of(new io.zmux.DatagramCopyPolicy.IndependentPair(
                    io.zmux.PipeId.of(first.id), io.zmux.PipeId.of(second.id))));
            var dg = s.datagrams();
            var primary = new DatagramFeedback.Path(first.id, false);
            var alternate = new DatagramFeedback.Path(second.id, false);
            assertEquals(Session.DatagramLossReport.ACCEPTED, dg.feedback().reportLoss(primary, 0, 1, 100, 5, 0));
            assertEquals(Session.DatagramLossReport.ACCEPTED, dg.feedback().reportLoss(alternate, 0, 1, 100, 0, 0));
            var opts = DatagramSendOptions.builder().copies(DatagramSendOptions.Copies.Adaptive.INSTANCE).urgent(urgent).distinct(false).build();
            dg.enqueueSingle(null, 0, new byte[1], Time.NEVER, opts, null);
            assertTrue(dg.write(writer(), first, 7));
            assertTrue(dg.queued(), "a copy is planned for the second pipe");
            dg.budget.copy(0, 1 << 20);
            assertFalse(dg.write(writer(), second, 7));
            assertEquals(urgent ? 1 : 0, s.stats().datagramCopyBudgetDropped(), "urgent=" + urgent);
        }
    }
}
