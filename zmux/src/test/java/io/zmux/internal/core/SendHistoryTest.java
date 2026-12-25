package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;



import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.wire.TransportParams;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static io.zmux.internal.buffer.OffsetPageBits.SIZE;
import static org.junit.jupiter.api.Assertions.*;

class SendHistoryTest {
    @Test void standaloneSendBlockReturnsToItsBudgetCacheOnlyAfterTheLastPin() {
        var budget = new MemoryBudget(16L << 20, null);
        var account = ConnFlow.reserveInitial(budget, 65536, 0, 0, true, 65535, false);
        var backing = new SendBacking(null, account, null, false);
        long initial = budget.used();
        try {
            var block = backing.block();
            assertNotNull(block);
            block.ref();
            block.unref();
            assertEquals(initial + SendBacking.BLOCK_CHARGE, budget.used());
            // Registration survives a concurrent trim or reuse by another host.
            var pools = (java.util.Map<?, ?>) Poke.get(budget.cache, "pools");
            assertTrue(pools.isEmpty());
            block.unref();
            assertEquals(initial, budget.used());
            assertFalse(pools.isEmpty());
            budget.limit(initial);
            assertEquals(0, budget.snapshot().idleCache());
            assertNull(backing.block());
        } finally {
            backing.close(() -> {});
            account.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void aContiguousPrepaidMarkNeedsNoArrayUntilSplit() {
        var ack = io.zmux.internal.buffer.OffsetPageBits.fixedPage();
        assertEquals(128, ack.add(61, 189));
        assertEquals(3, ack.add(58, 64));
        assertEquals(SIZE - 189, ack.add(189, SIZE));
        assertEquals(58, ack.next(0, true));
        assertEquals(SIZE, ack.next(58, false));
        assertNull(Poke.get(ack, "words"));
        var loss = io.zmux.internal.buffer.OffsetPageBits.fixedPage();
        assertEquals(58, loss.addMissing(0, SIZE, ack));
        assertEquals(7, ack.remove(62, 69));
        assertEquals(62, ack.next(58, false));
        assertEquals(69, ack.next(62, true));
        assertEquals(SIZE - 65, ack.covered(0, SIZE));
    }

    @Test void selectiveAckUsesTheFurthestPositionPerSegmentAndChargesSharedRootsOnce() {
        var budget = new MemoryBudget(32L << 20, null);
        var s = new Session(CoreConfig.builder().budget(budget).build(), 0);
        var root = new ReadBuf(ByteBuffer.allocate(1024), null);
        var q = new SendQueue();
        var other = new SendQueue();
        try {
            // Non-adjacent views remain distinct through page growth, wrap and shrink.
            for (int i = 0; i < 200; i++) {
                root.data().putInt(i * 5, i);
                q.writeRef(root.data().slice(i * 5, 4), root, false, null);
            }
            other.writeRef(root.data().slice(0, 4), root, false, null);
            for (int i = 199; i >= 0; i--) assertEquals(i, q.peek(i * 4L, 4).data().getInt());
            q.gaps(s.conn, 397, 799);
            q.gaps(s.conn, 797, 798);
            other.gaps(s.conn, 1, 3);
            assertEquals(1024, s.statsSnapshot().gauges().memory().gapPinned());
            q.release(798);
            assertEquals(2, q.peek(798, 4).data().remaining());
            other.drop();
            assertEquals(1024, s.statsSnapshot().gauges().memory().gapPinned());
            q.release(799);
            assertEquals(0, s.statsSnapshot().gauges().memory().gapPinned());
            assertEquals(1, q.peek(799, 4).data().remaining());
        } finally {
            other.drop();
            q.drop();
            root.unref();
            s.finishClose();
        }
    }

    @Test void firstReplyDispatchAndLossNeedNoNewGrant() throws Exception {
        var budget = new MemoryBudget(24L << 20, null);
        var ends = CounterSemanticsTest.establishedPair(builder -> {
            builder.budget(budget);
            builder.local().maxStreamsBidi = 2;
        });
        var s = ends[0];
        try {
            var a = s.streams.lookup(1, true);
            var b = s.streams.lookup(5, true);
            long cap = budget.used();
            budget.limit(cap);
            assertEquals(SIZE, s.send.write(a, ByteBuffer.allocate(SIZE), false));
            assertEquals(SIZE, s.send.write(b, ByteBuffer.allocate(SIZE), false));
            assertEquals(cap, budget.used());
            assertEquals(1536, SendHistory.PAGE_CHARGE);
            var batch = new Batch();
            assertTrue(s.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 0));
            assertEquals(2 * SIZE, a.snd.sent() + b.snd.sent());
            var cut = s.statsSnapshot().gauges().memory();
            assertEquals(2 * SIZE, cut.flightBytes());
            assertEquals(2 * SIZE, cut.retained());
            assertEquals(0, cut.sendBuffered());
            assertEquals(cut.committed(), cut.liveUniqueBacking() + cut.unfulfilledCreditReserve()
                    + cut.metadataReserve() + cut.unspentProgressWorkspace());
            assertEquals(cap, budget.snapshot().committed());
            assertEquals(cut.flightBytes(), budget.snapshot().flightBytes());
            s.writeDone(batch, null, 0);
            var ret = s.mp().retention;
            ret.reinjectPipe(s.pipes.get(0));
            assertEquals(SIZE, a.snd.mp().ret.history.resendBytes());
            assertTrue(s.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, Time.SECOND));
            s.writeDone(batch, null, Time.SECOND);
            assertEquals(0, a.snd.mp().ret.history.resendBytes());
            assertEquals(cap, budget.used());
            for (var st : new Stream[] {a, b}) ret.acked(FrameDesc.stream(st.id, 0, SIZE, false));
            assertEquals(0, ret.retained());
            assertEquals(0, a.snd.mp().ret.history.pageCount());
        } finally { for (var end : ends) end.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void resendCursorSurvivesPartialFramesAndPrefixAck() {
        var log = new FrameHistory();
        for (int off = 0; off < 30; off += 10) {
            var entry = new Retained(off + 10, FrameDesc.stream(0, off, 10, false), 0, null);
            entry.reinject();
            log.add(entry);
        }
        assertEquals(10, log.resendEnd(0, 0, 12, false));
        assertEquals(12, log.resendEnd(0, 10, 12, false));
        log.removeFirst();
        assertEquals(20, log.resendEnd(0, 12, 30, false));
        assertEquals(30, log.resendEnd(0, 20, 30, false));
        assertEquals(30, log.resendEnd(0, 20, 30, true));
        assertEquals(20, log.resendEnd(0, 10, 20, true));
        assertEquals(0, log.resendEnd(0, 0, 10, true));
    }

    @Test void selectiveAckAndLossAreExactForOneByteFragments() {
        var h = new SendHistory(null);
        long preamble = SIZE - 2;
        long end = 2L * SIZE;
        assertEquals(end, h.reserve(0, end));
        // Leave every even byte missing in the app data across a page boundary.
        for (int i = 0; i < 512; i++) {
            long offset = preamble + i * 2L + 1;
            h.acknowledge(offset, offset + 1, preamble);
        }
        h.lost(0, end);
        assertEquals(512, h.applicationAcked());
        assertEquals(end - 512, h.resendBytes());
        assertEquals(2, h.pageCount());
        assertEquals(preamble, h.resendEnd(0, preamble));
        assertEquals(preamble + 1, h.resendEnd(0, end));
        h.resent(0, preamble + 1);
        assertEquals(preamble + 2, h.nextResend(0));
        h.acknowledge(0, SIZE - 1, preamble);
        assertEquals(SIZE, h.prefix());
        assertEquals(513, h.applicationAcked());
        assertEquals(1, h.pageCount());
        h.acknowledge(SIZE, end, preamble);
        assertEquals(end, h.prefix());
        assertEquals(end - preamble, h.applicationAcked());
        assertEquals(Long.MAX_VALUE, h.nextResend(0));
        assertEquals(0, h.pageCount());
    }

    @Test void unacknowledgedRangesStopAtTheNextAcknowledgement() {
        var h = new SendHistory(null);
        h.reserve(0, 3 * SIZE);
        h.acknowledge(0, SIZE / 2, 0);
        h.acknowledge(SIZE + 2, 2 * SIZE, 0);
        assertEquals(SIZE / 2, h.nextUnacknowledged(0, 3 * SIZE));
        assertEquals(SIZE + 2, h.unacknowledgedEnd(SIZE / 2, 3 * SIZE));
        assertEquals(SIZE, h.unacknowledgedEnd(SIZE / 2, SIZE));
        assertEquals(2 * SIZE, h.nextUnacknowledged(SIZE + 2, 3 * SIZE));
        assertEquals(3 * SIZE, h.unacknowledgedEnd(2 * SIZE, 3 * SIZE));
        h.acknowledge(SIZE / 2, SIZE + 2, 0);
        assertEquals(2 * SIZE, h.nextUnacknowledged(0, 3 * SIZE));
        assertEquals(SIZE, h.nextUnacknowledged(0, SIZE));
    }

    @Test void overlappingReportsMatchAnOffsetReferenceModel() {
        var h = new SendHistory(null);
        var refAck = new java.util.BitSet();
        var refLoss = new java.util.BitSet();
        var rng = new java.util.Random(441);
        int end = 3 * SIZE;
        h.reserve(0, end);
        for (int i = 0; i < 1_024; i++) {
            int from = rng.nextInt(end);
            int to = Math.min(end, from + rng.nextInt(193));
            switch (rng.nextInt(3)) {
                case 0 -> {
                    h.acknowledge(from, to, 17);
                    refAck.set(from, to);
                    refLoss.clear(from, to);
                }
                case 1 -> {
                    h.lost(from, to);
                    refLoss.set(from, to);
                    refLoss.andNot(refAck);
                }
                default -> {
                    h.resent(from, to);
                    refLoss.clear(from, to);
                }
            }
            long next = refLoss.isEmpty() ? Long.MAX_VALUE : refLoss.nextSetBit(0);
            assertEquals(refAck.nextClearBit(0), h.prefix());
            assertEquals(refAck.get(17, end).cardinality(), h.applicationAcked());
            assertEquals(refLoss.cardinality(), h.resendBytes());
            assertEquals(next, h.nextResend(0));
            if (next != Long.MAX_VALUE) assertEquals(refLoss.nextClearBit((int) next), h.resendEnd(next, end));
        }
    }

    @Test void orderedSendingAndAckRentNoSparseNodes() {
        var h = new SendHistory(null);
        long off = 0;
        for (int i = 0; i < 512; i++) {
            assertEquals(3 * SIZE, h.reserve(off, 3 * SIZE));
            assertTrue(h.pageCount() > 0);
            h.acknowledge(off, off + 3 * SIZE, 0);
            assertEquals(0, h.markedPages());
            assertEquals(0, h.pageCount());
            off += 3 * SIZE;
        }
        assertEquals(off, h.applicationAcked());
    }

    @Test void spliceReceiptKeepsItsOwnSegmentAndSurvivesQueueRelease() {
        var q = new SendQueue();
        var root = new ReadBuf(ByteBuffer.allocate(2), null);
        var settled = new AtomicInteger();
        var first = new CarrierCharge(1, false, unused -> settled.incrementAndGet());
        var second = new CarrierCharge(1, false, unused2 -> settled.incrementAndGet());
        var batch = new Batch();
        try {
            q.writeRef(root.data().slice(0, 1), root, false, new CarrierCharge.Slice(first, 0));
            q.writeRef(root.data().slice(1, 1), root, false, new CarrierCharge.Slice(second, 0));
            first.release();
            second.release();
            var a = q.peek(0, 2);
            assertEquals(1, a.data().remaining(), "adjacent receipts do not merge under a single descriptor");
            a.attachReceipt(batch);
            q.keepReceipts(1);
            assertEquals(1, settled.get(), "reset abandoned only the second range");
            assertEquals(0, q.peek(1, 1).receiptBytes());
            q.drop();
            assertEquals(1, settled.get(), "the batch still owns the first receipt");
            batch.discard();
            assertEquals(2, settled.get());
        } finally {
            q.drop();
            batch.discard();
            root.unref();
        }
    }

    @Test void aFullAccountStillTracksAndRetransmitsThenReusesItsPrepaidPages() {
        long credit = ConnFlow.MIN_INITIAL_WINDOW;
        long metadata = ReceiveLayout.STREAM_CHARGE + SendHistory.PAGE_CHARGE;
        long cap = ConnFlow.working(true) + credit * ConnFlow.RECEIVE_COST + metadata + SendBacking.PREAMBLE_CHARGE;
        var budget = new MemoryBudget(cap, null);
        var account = ConnFlow.reserveInitial(budget, credit, 0, 0, true, 65535, false);
        assertEquals(1, account.reserveStreams(1, metadata, SendBacking.PREAMBLE_CHARGE));
        var notifications = new AtomicInteger();
        var conn = new ConnFlow(credit, () -> {}, account, true, notifications::incrementAndGet);
        var backing = conn.newBacking(new Stream(true, true).snd, true);
        var h = backing.newHistory();
        long floorEnd = (long) SIZE * (1 + SendHistory.SPACE_PAGES);
        try {
            var room = new AtomicInteger();
            conn.onRoom(room::incrementAndGet);
            assertEquals(floorEnd, h.reserve(0, floorEnd + SIZE));
            assertEquals(0, h.allowed(floorEnd, 1));
            h.lost(0, SIZE);
            h.resent(0, SIZE / 2);
            assertEquals(SIZE / 2, h.nextResend(0));
            assertEquals(cap, budget.used());
            assertEquals(0, notifications.get());

            h.acknowledge(0, SIZE, 0);
            assertEquals(1, room.getAndSet(0));
            conn.backingRoom();
            assertEquals(1, notifications.get());
            assertEquals(SIZE, h.reserve(floorEnd, SIZE), "one prepaid page became available under full pressure");
            assertEquals(cap, budget.used());

            assertEquals(0, h.reserve(floorEnd + SIZE, SIZE));
            budget.limit(cap + SendHistory.PAGE_CHARGE);
            assertEquals(1, room.get());
            conn.backingRoom();
            assertEquals(2, notifications.get(), "optional space woke the owner");
            assertEquals(SIZE, h.reserve(floorEnd + SIZE, SIZE));
            assertEquals(cap + SendHistory.PAGE_CHARGE, budget.used());
            budget.limit(cap);
            assertEquals(cap + SendHistory.PAGE_CHARGE, budget.used());

            h.finish(floorEnd + SIZE); // Speculative page after a short record was not committed.
            assertEquals(cap + SendHistory.PAGE_CHARGE, budget.used(), "a returned page refills the send space first");
            h.acknowledge(SIZE, 2 * SIZE, 0);
            assertEquals(cap + SendHistory.PAGE_CHARGE, budget.used());
        } finally {
            h.close();
            backing.close(() -> {});
            account.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void ackAndPipeRetirementUnlinkBothCopyIndexesBeforeReturningTheCharge() throws Exception {
        var budget = new MemoryBudget(16L << 20, null);
        var builder = CoreConfig.builder().budget(budget);
        builder.local().present |= TransportParams.MULTIPATH;
        var s = PipeTargetTest.session(builder);
        try {
            s.streams.peerLimits(10, 0);
            var st = s.streams.openStream(true);
            s.streams.allocId(st);
            int n = 16;
            assertEquals(n, s.send.write(st, ByteBuffer.allocate(n), false));
            assertEquals(n, st.snd.reserveHistory(0, n));
            s.send.dataWritten(st, n, false);

            var pipe = s.pipes.get(0);
            var ret = s.mp().retention;
            var target = pipe.mp().ret.copyQ();
            long committed = budget.used();
            budget.limit(committed + Retention.COPY_CHARGE);
            assertTrue(ret.queueCopy(st, 0, n, false, target));
            assertEquals(n, ret.copiesOutstanding());
            assertFalse(ret.queueCopy(st, 0, n, false, target), "a second pending copy has no physical backing");
            budget.limit(committed);
            assertEquals(committed + Retention.COPY_CHARGE, budget.used());

            ret.acked(FrameDesc.stream(st.id, 0, n, false));
            assertTrue(target.isEmpty(), "the stream ACK removes the target's pending reference");
            assertEquals(0, ret.copiesOutstanding());
            committed -= SendBacking.BLOCK_CHARGE; // The acknowledged data's block.
            assertEquals(committed, budget.used());

            budget.limit(committed + Retention.COPY_CHARGE);
            assertTrue(ret.queueCopy(st, n, n, true, target));
            ret.dropCopies(pipe);
            assertTrue(target.isEmpty());
            assertEquals(0, ret.copiesOutstanding());
            budget.limit(committed);
        } finally { s.finishClose(); }
        assertEquals(0, budget.used());
    }
}
