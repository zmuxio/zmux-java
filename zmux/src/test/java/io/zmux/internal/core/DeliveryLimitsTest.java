package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

/**
 * What a batch records as the limits of its bytes when it is sent, how they survive absorption into a newer batch, and
 * what an advance takes into the delivery window.
 */
class DeliveryLimitsTest {
    private final DeliveryWindowTest.Rig r = new DeliveryWindowTest.Rig();

    /** Writes a batch of n stream bytes through the engine's send accounting, as a write does. */
    private void send(long n, boolean restricted) {
        long start = r.lane.tx.pos();
        Poke.set(r.lane.tx, "pos", start + n);
        var w = new WriteHandoff();
        w.addFrame(FrameDesc.stream(1, 0, n, false));
        w.addRecord((int) n, true, false);
        if (restricted) w.constrainDelivery();
        r.engine.onSent(r.pipe, r.lane, start, w, 0, 0);
    }

    private int last() { return r.ps.samples().get(r.ps.samples().size() - 1).limits(); }

    private void ack(long pos) { r.ack(pos, 0, 0, 0); }

    /**
     * The limits a batch records: none for a new pipe's start (whose rate samples R_p takes as application-limited), a
     * bubble while an observed application-limited moment is in flight and no longer once the acknowledgements reach
     * it, and a credit block's while its bytes are.
     */
    @Test
    void aBatchRecordsTheLimitsInFlightWhenItIsSent() {
        send(100, false);
        assertTrue(r.ps.samples().get(0).bubble(), "R_p's bubble of a new pipe");
        assertEquals(0, r.ps.samples().get(0).limits());
        r.ps.appMoment(r.ps.so()); // nothing waits: an application-limited moment at 100
        send(100, false);
        assertEquals(DeliveryWindow.BUBBLE, last());
        ack(100); // the acknowledgements reach the moment's position
        send(100, false);
        assertEquals(0, last());
        r.ps.creditMoment(r.ps.so()); // data waits for credit when the write opportunity ends
        send(100, false);
        assertEquals(DeliveryWindow.CREDIT, last());
        send(100, true);
        assertEquals(DeliveryWindow.CREDIT | DeliveryWindow.RESTRICTED, last());
    }

    /**
     * Redundant copies neither prove nor disprove a backlog: a batch of copies alone carries no stream data and no
     * restriction, and a copy beside fresh data adds none of its own.
     */
    @Test
    void copiesLeaveTheBatchNeutral() {
        long start = r.lane.tx.pos();
        Poke.set(r.lane.tx, "pos", start + 100);
        var w = new WriteHandoff();
        w.addFrame(FrameDesc.copy(1, 0, 100, false));
        w.addRecord(100, true, false);
        r.engine.onSent(r.pipe, r.lane, start, w, 0, 0);
        var sample = r.ps.samples().get(r.ps.samples().size() - 1);
        assertFalse(sample.streamData(), "a batch of copies alone is no stream data");
        assertEquals(0, sample.limits() & DeliveryWindow.RESTRICTED);
        var mixed = new WriteHandoff();
        mixed.addFrame(FrameDesc.copy(1, 0, 100, false));
        assertFalse(mixed.streamData());
        mixed.addFrame(FrameDesc.stream(2, 0, 10, false));
        assertTrue(mixed.streamData(), "the fresh data beside the copy is stream data");
    }

    /** A batch absorbed into the newest sample, when the sample space is full, keeps its limits. */
    @Test
    void absorbedBatchesKeepTheirLimits() {
        int capacity = r.lane.log.capacity();
        for (int i = 0; i < capacity - 1; i++) send(10, false);
        send(10, true);
        send(10, false); // absorbed into the restricted one
        assertEquals(capacity, r.ps.samples().size());
        assertEquals(DeliveryWindow.RESTRICTED, last());
        // An advance into the absorbed batch alone still takes its limits.
        r.engine.openDelivery(r.pipe, 0, 0, 0, false, true, false);
        ack(r.ps.so() - 15);
        assertTrue(r.ps.delivery.isOpen());
        assertEquals(DeliveryWindow.RESTRICTED, r.ps.delivery.limits());
    }

    /** An advance that acknowledges part of a batch takes that batch's limits into the window. */
    @Test
    void aPartlyAcknowledgedBatchContributesItsLimits() {
        r.send(100, 0, 0);
        r.send(100, 0, DeliveryWindow.BUBBLE);
        ack(10);
        r.engine.openDelivery(r.pipe, 0, 0, 0, false, true, false);
        ack(150); // all of the first batch, part of the second
        assertTrue(r.ps.delivery.isOpen());
        assertEquals(DeliveryWindow.BUBBLE, r.ps.delivery.limits());
    }
}
