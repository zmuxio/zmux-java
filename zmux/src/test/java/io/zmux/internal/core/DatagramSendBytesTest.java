package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.DatagramCopyPolicy;
import io.zmux.DatagramSendOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The session's datagram send byte bound ({@code send_bytes}) and copy degradation counts. */
@Timeout(30)
class DatagramSendBytesTest {
    @Test void originalAndCopyShareThePaidEncodingUntilBothBatchesReturn() throws Exception {
        var ledger = new io.zmux.internal.memory.MemoryBudget(16L << 20, null);
        var s = PipeTargetTest.session(CoreConfig.builder().budget(ledger).datagrams(true).probation(0)
                .datagramCopyPolicy(new DatagramCopyPolicy(2, 100, false)));
        try {
            for (int i = 0; i < 2; i++) PipeTargetTest.appendOut(s, true, Attach.OUT_ACTIVE, Attach.IN_NONE);
            s.setWritable(0, 0, false, 0);
            var dg = s.datagrams();
            dg.peer(65535, 65535, true);
            long initial = ledger.used();
            long refundable = ledger.snapshot().netReleasable();
            var first = writer();
            var second = writer();
            dg.enqueueSingle(null, 0, new byte[600], Time.NEVER, duplicate(2), null);
            assertTrue(dg.write(first, pipe(s, 0), 7));
            assertTrue(dg.write(second, pipe(s, 1), 7));
            long encoding = ledger.used() - initial;
            assertTrue(encoding > 600);
            assertEquals(refundable, ledger.snapshot().netReleasable());
            first.b().discard();
            assertEquals(initial + encoding, ledger.used());
            second.b().discard();
            assertEquals(initial, ledger.used());
            var capsule = dg.packetRoot(619, false, true);
            assertEquals(619, ledger.snapshot().capsuleBacking());
            capsule.ref();
            capsule.unref();
            assertEquals(619, s.statsSnapshot().gauges().memory().capsuleBacking());
            capsule.unref();
            assertEquals(0, ledger.snapshot().capsuleBacking());
            assertEquals(initial, ledger.used());
        } finally { s.finishClose(); }
        assertEquals(0, ledger.used());
    }

    private static Session session(long sendBytes, int maxCopies, int pipes) throws Exception {
        var session = PipeTargetTest.session(CoreConfig.builder().datagrams(true).probation(0).datagramSendBytes(sendBytes)
                .datagramCopyPolicy(new DatagramCopyPolicy(maxCopies, 100, false)));
        for (int i = 0; i < pipes; i++) PipeTargetTest.appendOut(session, true, Attach.OUT_ACTIVE, Attach.IN_NONE);
        session.setWritable(0, 0, false, 0);
        session.datagrams().peer(65535, 65535, true);
        return session;
    }

    private static DatagramSendOptions duplicate(int n) {
        return DatagramSendOptions.builder().copies(new DatagramSendOptions.Copies.Duplicate(n)).distinct(false).build();
    }

    private static RecordWriter writer() {
        var w = new RecordWriter();
        w.init(new Batch(), Framing.BYTES, 65535, Session.DEFAULT_BATCH);
        return w;
    }

    private static Pipe pipe(Session s, int index) {
        return s.pipes().all().stream().filter(p -> p.id != 0).skip(index).findFirst().orElseThrow();
    }

    /** Copies waiting for dispatch take room from originals: one bound for both. */
    @Test void copiesAndOriginalsShareTheBound() throws Exception {
        var s = session(1000, 2, 2);
        var dg = s.datagrams();
        dg.enqueueSingle(null, 0, new byte[600], Time.NEVER, duplicate(2), null);
        assertTrue(dg.write(writer(), pipe(s, 0), 7)); // the original goes, its copy waits for the other pipe
        assertEquals(600, dg.sendBytes(), "the waiting copy is held");
        assertFalse(dg.sendFits(null, 1, 600, false), "an original fits beside a copy that fills the bound");
        assertTrue(dg.sendFits(null, 1, 400, false));
    }

    /** An original that does not fit drops the oldest queued originals; one larger than the bound stays alone. */
    @Test void anOriginalEvictsByBytes() throws Exception {
        var s = session(1000, 1, 1);
        var dg = s.datagrams();
        dg.enqueueSingle(null, 0, new byte[600], Time.NEVER, duplicate(1), null);
        dg.enqueueSingle(null, 0, new byte[600], Time.NEVER, duplicate(1), null);
        assertEquals(600, dg.sendBytes());
        dg.enqueueSingle(null, 0, new byte[5000], Time.NEVER, duplicate(1), null);
        assertEquals(5000, dg.sendBytes(), "kept alone");
    }

    /** A copy that does not fit is not made; each requested copy not made counts once. */
    @Test void copiesBeyondTheBoundAreBudgetDegradationsCountedPerCopy() throws Exception {
        var s = session(500, 3, 3);
        var dg = s.datagrams();
        dg.enqueueSingle(null, 0, new byte[400], Time.NEVER, duplicate(3), null);
        assertTrue(dg.write(writer(), pipe(s, 0), 7));
        assertEquals(400, dg.sendBytes(), "one copy made");
        assertEquals(1, s.stats().datagramCopyBudgetDropped());
    }

    /** A planning that wanted two copies and made none counts two. */
    @Test void aDeniedPlanningCountsEveryMissingCopy() throws Exception {
        var s = session(1 << 20, 3, 3);
        var dg = s.datagrams();
        dg.budget.copy(0, 1 << 20); // the copy rate budget is spent
        dg.enqueueSingle(null, 0, new byte[10], Time.NEVER, duplicate(3), null);
        assertTrue(dg.write(writer(), pipe(s, 0), 7));
        assertEquals(2, s.stats().datagramCopyBudgetDropped());
    }

    /** Only fate evidence stopped the copy: it is an independence degradation, not a path one as well. */
    @Test void independenceIsItsOwnCategory() throws Exception {
        var s = session(1 << 20, 2, 2);
        var dg = s.datagrams();
        var distinct = DatagramSendOptions.builder().copies(new DatagramSendOptions.Copies.Duplicate(2)).distinct(true).build();
        dg.enqueueSingle(null, 0, new byte[10], Time.NEVER, distinct, null);
        assertTrue(dg.write(writer(), pipe(s, 0), 7));
        assertEquals(1, s.stats().datagramCopyIndependenceDropped());
        assertEquals(0, s.stats().datagramCopyPathDropped());
    }

    /** A session whose two extra pipes each have a carrier channel that takes any datagram natively. */
    private static Session nativeSession(int sendQueue, long sendBytes) throws Exception {
        var session = PipeTargetTest.session(CoreConfig.builder().datagrams(true).probation(0)
                .datagramSendQueue(sendQueue).datagramSendBytes(sendBytes)
                .datagramCopyPolicy(new DatagramCopyPolicy(2, 100, false)));
        Features f = session.features();
        Poke.set(session, "feat", new Features(f.role(), f.goAway(), f.preamble(), f.priority(), f.flows(), f.multipath(),
                f.pipeAck(), f.resume(), f.lanesOut(), f.lanesIn(), f.joinSecurityUnavailable(), true, false,
                f.ackTime(), f.peerQuality()));
        DatagramChannel channel = new DatagramChannel() {
            @Override public long channelStreamId() { return io.zmux.internal.wire.ChannelDatagram.NO_ID; }
            @Override public int maxChannelDatagram() { return 1200; }
        };
        for (int i = 0; i < 2; i++) {
            var info = new CarrierInfo(Framing.BYTES, false, false, false, false).withChannel(channel);
            session.pipes().add(new Pipe(session.pipes().all().size() * 2L, null, new Pipe.OutDir(info),
                    new Attach(true, 2, 0, 0, 0, -1, Double.NaN, Attach.OUT_ACTIVE, Attach.IN_NONE, false, 0), null));
        }
        session.setWritable(0, 0, false, 0);
        session.datagrams().peer(65535, 65535, true);
        return session;
    }

    /**
     * While its copies are planned a native original is both still queued and an unsettled submission: it counts
     * once in send_queue and once in send_bytes, and each copy adds its own entry and bytes.
     */
    @Test void aNativeOriginalCountsOnceWhileItsCopiesArePlanned() throws Exception {
        for (var c : new int[][] {{2, 200, 1}, {1, 200, 0}, {2, 199, 0}}) {
            var s = nativeSession(c[0], c[1]);
            var native_ = DatagramSendOptions.builder().carriage(DatagramSendOptions.Carriage.REQUIRE_NATIVE).copies(new DatagramSendOptions.Copies.Duplicate(2)).distinct(false).build();
            s.datagrams().enqueueSingle(null, 0, new byte[100], Time.NEVER, native_, null);
            var tickets = new java.util.ArrayList<Datagrams.ChannelSent>();
            s.pollChannel(pipe(s, 0).id, new java.util.ArrayList<>(), tickets, 0);
            assertEquals(1, tickets.size(), "the original goes natively");
            String bound = "send_queue " + c[0] + ", send_bytes " + c[1];
            assertEquals(c[2] == 1 ? 200 : 100, s.datagrams().sendBytes(), bound);
            assertEquals(1 - c[2], s.stats().datagramCopyBudgetDropped(), bound);
        }
    }

    @Test void configuration() {
        var b = io.zmux.ZmuxConfig.builder();
        assertThrows(IllegalArgumentException.class, () -> b.datagram(io.zmux.DatagramConfig.builder().sendBytes(0).build()));
        assertThrows(IllegalArgumentException.class, () -> b.datagram(io.zmux.DatagramConfig.builder().sendBytes(-1).build()));
        assertEquals(1L << 20, io.zmux.ZmuxConfig.DEFAULT_DATAGRAM_SEND_BYTES);
    }
}
