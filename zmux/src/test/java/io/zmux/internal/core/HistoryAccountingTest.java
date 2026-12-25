package io.zmux.internal.core;

import io.zmux.internal.memory.MemoryBudget;
import org.junit.jupiter.api.Test;

import static io.zmux.internal.buffer.OffsetPageBits.SIZE;
import static org.junit.jupiter.api.Assertions.*;

final class HistoryAccountingTest {
    @Test void localSendIndexConvertsToLiveEvenWithoutAReceiveDirection() throws Exception {
        var ledger = new MemoryBudget(32L << 20, null);
        var s = new Session(CoreConfig.builder().budget(ledger).build(), 0);
        try {
            long initial = ledger.snapshot().liveUniqueBacking();
            var st = s.streams.openStream(false);
            assertEquals(initial + ReceiveLayout.STREAM_CHARGE, ledger.snapshot().liveUniqueBacking());
            s.send.cancelUnopened(st);
            assertEquals(initial, ledger.snapshot().liveUniqueBacking());
        } finally { s.finishClose(); }
        assertEquals(0, ledger.used());
    }

    @Test void selectiveMarksConvertThePrepaidPageOnlyOnce() throws Exception {
        var budget = new MemoryBudget(32L << 20, null);
        var ends = CounterSemanticsTest.establishedPair(builder -> builder.budget(budget));
        var s = ends[0];
        try {
            for (var stream : new Stream[] {s.streams.openStream(true), s.streams.lookup(1, true)}) {
                var history = stream.snd.backing().newHistory();
                var before = budget.snapshot();
                assertEquals(SIZE, history.reserve(0, SIZE));
                history.acknowledge(1, 2, 0);
                history.lost(2, SIZE);
                var marked = budget.snapshot();
                assertEquals(before.committed(), marked.committed());
                assertEquals(before.liveUniqueBacking() + SendHistory.PAGE_CHARGE, marked.liveUniqueBacking());
                assertEquals(SendHistory.PAGE_CHARGE, before.metadataReserve() - marked.metadataReserve());
                history.acknowledge(0, SIZE, 0);
                assertEquals(before.liveUniqueBacking(), budget.snapshot().liveUniqueBacking());
                assertEquals(SIZE, history.reserve(SIZE, SIZE));
                history.lost(SIZE, 2 * SIZE);
                history.close();
                assertEquals(before.liveUniqueBacking(), budget.snapshot().liveUniqueBacking());
            }
        } finally { for (var end : ends) end.finishClose(); }
        assertEquals(0, budget.used());
    }

    /** The window tuner is optional and waits for room. The rate estimate paces the pipe: it takes every sample. */
    @Test void aFullBudgetHoldsBackTheTunerButNoRateSample() {
        var budget = new MemoryBudget(32L << 20, null);
        var s = PipeTargetTest.session(CoreConfig.builder().budget(budget));
        try {
            var reports = new PeerQuality(s.pipes, s.stats, Time.SECOND, Time.SECOND, s.conn.receiveAccount(),
                    java.util.function.LongUnaryOperator.identity());
            var rate = s.pipes.get(0).out().snd.re();
            rate.bind(reports);
            long idle = budget.used();
            budget.limit(idle);
            assertNull(Tuner.create(s.tuner));
            assertEquals(1000, rate.sample(1000, false, 0, true, 0));
            assertEquals(1000, rate.value());
            assertTrue(rate.advance(1, 2));
            assertEquals(5e6, rate.sample(5e6, false, 0, true, 1));
            assertEquals(5e6, rate.value());
            assertEquals(idle, budget.used());
            budget.limit(32L << 20);
            var scope = Tuner.create(s.tuner);
            assertNotNull(scope);
            assertEquals(idle + Tuner.CHARGE, budget.used());
            assertEquals(RateEstimator.WINDOW + 1, reports.deadline());
            reports.expire(RateEstimator.WINDOW + 2);
            assertEquals(Time.NEVER, reports.deadline());
            scope.close();
            scope.close();
            assertEquals(idle, budget.used());
        } finally { s.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void attachedHistoryTransfersOnceAndRestoresTheCarrierReserveBeforeClose() {
        var ledger = new MemoryBudget(32L << 20, null);
        var s = PipeTargetTest.session(CoreConfig.builder().budget(ledger));
        var lease = ledger.acquireCarrier(new Object(), 0, Batch.ENCODING_WORKSPACE);
        assertNotNull(lease);
        try {
            s.bindCarrier(lease);
            var lane = s.pipes.get(0).out().lane(0);
            var before = ledger.snapshot();
            lane.log.activate(s.conn);
            var workspace = new io.zmux.internal.buffer.WriteWorkspace();
            workspace.fundHistory(lease);
            lane.log.attach(workspace);
            var active = ledger.snapshot();
            assertEquals(before.committed(), active.committed());
            assertEquals(before.liveUniqueBacking() + FrameHistory.FLOOR, active.liveUniqueBacking());
            assertEquals(FrameHistory.FLOOR, active.totals().carrierBacking());
            assertEquals(active.totals().carrierBacking(), s.conn.receiveAccount().snapshot().carrierBacking());
            assertEquals(before.unspentProgressWorkspace() - FrameHistory.FLOOR, active.unspentProgressWorkspace());
            lane.retire();
            assertEquals(before.liveUniqueBacking(), ledger.snapshot().liveUniqueBacking());
            assertEquals(0, ledger.snapshot().totals().carrierBacking());
        } finally {
            s.finishClose();
            lease.run();
        }
        assertEquals(0, ledger.used());
    }

    @Test void aHistoryLeaseActivatedBeforeBindingCarriesItsOwnAllocation() {
        var ledger = new MemoryBudget(32L << 20, null);
        var s = PipeTargetTest.session(CoreConfig.builder().budget(ledger));
        var lease = ledger.acquireCarrier(new Object(), 0, Batch.ENCODING_WORKSPACE);
        assertNotNull(lease);
        try {
            var lane = s.pipes.get(0).out().lane(0);
            var workspace = new io.zmux.internal.buffer.WriteWorkspace();
            workspace.fundHistory(lease);
            lane.log.attach(workspace);
            lane.log.activate(s.conn);
            assertEquals(FrameHistory.FLOOR, ledger.snapshot().carrierBacking());
            assertEquals(0, s.conn.receiveAccount().snapshot().carrierBacking());
            s.bindCarrier(lease);
            assertEquals(FrameHistory.FLOOR, s.conn.receiveAccount().snapshot().carrierBacking());
            var closing = workspace.drain().thenRun(lease);
            assertFalse(closing.toCompletableFuture().isDone());
            lane.retire();
            assertTrue(closing.toCompletableFuture().isDone());
            assertEquals(0, ledger.snapshot().carrierCommitted());
            assertEquals(0, s.conn.receiveAccount().snapshot().carrierBacking());
        } finally {
            s.finishClose();
            lease.run();
        }
    }

    @Test void encodedBatchLeavesNoReferenceInTheReusableWriter() throws Exception {
        var ends = CounterSemanticsTest.establishedPair(builder -> {});
        var s = ends[0];
        try {
            var stream = s.streams.openStream(true);
            assertEquals(SIZE, s.send.write(stream, java.nio.ByteBuffer.allocate(SIZE), false));
            var batch = new Batch();
            assertTrue(s.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 0));
            s.writeDone(batch, null, 0);
            assertNull(((RecordWriter) Poke.get(s.tx, "writer")).b());
        } finally { for (var end : ends) end.finishClose(); }
    }

    @Test void pingAndDeliveryMarksKeepTheirSlotsThroughTrimming() {
        var budget = new MemoryBudget(32L << 20, null);
        var s = PipeTargetTest.session(CoreConfig.builder().budget(budget));
        try {
            var out = s.pipes.get(0).out();
            var lane = out.lane(0);
            long before = budget.snapshot().liveUniqueBacking();
            lane.log.activate(s.conn);
            lane.log.activate(s.conn);
            assertEquals(before + FrameHistory.FLOOR, budget.snapshot().liveUniqueBacking());
            lane.log.extend(s.conn, lane, FrameHistory.SLOTS);
            for (int i = 1; i <= 2 * FrameHistory.SLOTS; i++) lane.rememberPing(i);
            lane.log.trim(lane, 0);
            assertTrue(lane.log.capacity() >= 2 * FrameHistory.SLOTS);
            var ends = (LongList) Poke.get(out.snd, "deliveryEnds");
            for (int i = 1; i <= 2 * FrameHistory.SLOTS; i++) ends.add(i);
            assertEquals(2 * FrameHistory.SLOTS, out.snd.historySize());
            s.pipes.releaseHistory();
            assertEquals(before, budget.snapshot().liveUniqueBacking());
            assertEquals(0, out.snd.historySize());
        } finally { s.finishClose(); }
    }
}
