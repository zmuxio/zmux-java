package io.zmux.internal.core;

import io.zmux.internal.buffer.WriteWorkspace;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class FrameHistoryTest {
    @Test void exhaustedBudgetStillEncodesOneMaximumRecordAndExpansionFollowsTheLastPin() {
        var ledger = new io.zmux.internal.memory.MemoryBudget(16L << 20, null);
        var account = ConnFlow.reserveInitial(ledger, 16384, 1, 1, false, 65535, false);
        var conn = new ConnFlow(16384, () -> {}, account, false, () -> {});
        var batch = new Batch();
        batch.workspace(new WriteWorkspace());
        long initial = ledger.used();
        ledger.limit(initial);
        conn.refresh(new Stream(true, true).snd, Session.DEFAULT_BATCH, Session.DEFAULT_BATCH, false, 0, false);
        for (boolean expanded : new boolean[] {false, true}) {
            if (expanded) ledger.limit(16L << 20);
            assertTrue(batch.beginEncoding(0, 0));
            var writer = new RecordWriter();
            int max = batch.fund(conn, Session.DEFAULT_BATCH, 0, false);
            assertEquals(expanded, batch.expanded());
            assertEquals(expanded ? Session.DEFAULT_BATCH : 65543, max);
            writer.init(batch, Framing.BYTES, 65535, max);
            assertTrue(writer.frame(65535, true, bb -> bb.put(new byte[65535])));
            writer.end();
            assertEquals(65539, batch.bytes());
            var held = batch.retain();
            batch.discard();
            assertEquals(expanded, ledger.used() > initial);
            held.close();
            assertEquals(initial, ledger.used());
        }
        account.close();
        assertEquals(0, ledger.used());
    }

    @Test void paidHistoryGrowsAndRefundsOnAckOrRetirement() {
        var budget = new io.zmux.internal.memory.MemoryBudget(24L << 20, null);
        Session s = PipeTargetTest.session(CoreConfig.builder().budget(budget));
        var lane = s.pipes.get(0).out().lane(0);
        long idle = budget.used();
        budget.limit(idle);
        lane.log.extend(s.conn, lane, FrameHistory.SLOTS - 1);
        assertEquals(FrameHistory.SLOTS, lane.log.capacity());
        budget.limit(24L << 20);
        lane.log.extend(s.conn, lane, FrameHistory.SLOTS - 1);
        assertTrue(lane.log.capacity() > FrameHistory.SLOTS);
        assertTrue(budget.used() > idle);
        lane.log.trim(lane, 0);
        assertEquals(FrameHistory.SLOTS, lane.log.capacity());
        lane.log.extend(s.conn, lane, FrameHistory.SLOTS - 1);
        s.finishClose();
        assertEquals(0, budget.used());
    }

    @Test void tinyFramesCannotSpendUnboundedEncoderDescriptors() {
        var batch = new Batch();
        batch.workspace(new WriteWorkspace());
        assertTrue(batch.beginEncoding(0, 0));
        var writer = new RecordWriter();
        writer.init(batch, Framing.BYTES, 16384, Session.DEFAULT_BATCH);
        for (int i = 0; i < Batch.MAX_CODEC_ENTRIES; i++) {
            assertTrue(writer.frame(1, false, bb -> bb.put((byte) 0)));
        }
        assertFalse(writer.frame(1, false, bb -> fail("refused frames are never encoded")));
        writer.end();
        assertTrue(batch.bytes() < Session.DEFAULT_BATCH);
        batch.discard();
        assertTrue(batch.ready());
    }

    @Test void fullFrameHistoryStopsLoggedWritesWithoutHoldingAcknowledgements() {
        Session session = PipeTargetTest.session(CoreConfig.builder());
        Pipe pipe = session.pipes.get(0);
        var lane = pipe.out().lane(0);
        var desc = FrameDesc.id(FrameDesc.Kind.MAX_DATA, 0);
        for (int i = 1; i <= FrameHistory.SLOTS; i++) lane.log.add(new Retained(i, desc, 0, null));
        var signals = new java.util.concurrent.atomic.AtomicInteger();
        session.pipes.sharedWriter(signals::incrementAndGet);
        session.pipes.writer(pipe.id, lane.lane, () -> fail("no write was claimed"), null);

        var batch = new Batch();
        var writer = new RecordWriter();
        writer.init(batch, Framing.BYTES, 16384, Session.DEFAULT_BATCH);
        writer.retainFor(pipe, lane.log.room());
        assertFalse(writer.trackedFrame(1, false, bb -> bb.put((byte) 0), desc));
        assertTrue(writer.frame(1, false, bb -> bb.put((byte) 0)), "an ACK needs no retransmission slot");
        writer.end();
        assertEquals(1, batch.messageCount());
        assertEquals(0, lane.log.room());

        session.mp().retention.ackLog(lane, 0);
        assertEquals(0, signals.get());
        session.mp().retention.ackLog(lane, 1);
        assertEquals(1, signals.get());
        assertEquals(1, lane.log.room());
        batch.discard();
    }
}
