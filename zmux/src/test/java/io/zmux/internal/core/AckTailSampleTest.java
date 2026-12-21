package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.TransportParams;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A PIPE_PING followed by a batch that elicits nothing (the acknowledgement of the peer's PIPE_PONG): the peer's ACK
 * Delay counts from the later batch's arrival, so the RTT sample is taken from that batch's send time (MULTIPATH.md
 * Section 6.2, send_time(byte Position - 1)), not from the PIPE_PING's. An advance ending in an earlier one of several
 * such batches has no known send time and gives no RTT sample.
 */
class AckTailSampleTest {
    private static final long MS = Time.MILLISECOND;
    private final CarrierInfo info = new CarrierInfo(Framing.BYTES, false, false, false, true);
    private final Pipe pipe = new Pipe(0, null, new Pipe.OutDir(info), null, null);
    private final Pipe.OutLane lane = pipe.out().lanes.getFirst();
    private final List<Long> sampled = new ArrayList<>();
    private final AckEngine engine;

    AckTailSampleTest() {
        TransportParams none = new TransportParams();
        Pacer pacer = new Pacer(CoreConfig.defaults(), 65536, AckEngine.peerDelay(none), null, true);
        engine = new AckEngine(none, none, List.of(pipe), pacer, new AckEngine.Port() {
            @Override public void activity() { }
            @Override public void rttSampled(Pipe pipe, long min) { sampled.add(min); }
            @Override public void advanced(Pipe p, Pipe.OutLane ol, boolean cum) { }
            @Override public boolean quiet() { return false; }
        });
    }

    /** Sends one record of size bytes at now; returns the lane position after it. */
    private long send(int size, boolean elicits, long now) {
        return send(lane, size, elicits, now);
    }

    private long send(Pipe.OutLane ol, int size, boolean elicits, long now) {
        WriteHandoff w = new WriteHandoff();
        w.addRecord(size, elicits, true);
        return send(ol, w, now);
    }

    private long send(Pipe.OutLane ol, WriteHandoff w, long now) {
        long start = ol.tx.pos();
        Poke.set(ol.tx, "pos", start + w.position());
        engine.onSent(pipe, ol, start, w, now, 0);
        return ol.tx.pos();
    }

    private void ack(long pos, long delay, long now) {
        ack(lane, pos, delay, now);
    }

    private void ack(Pipe.OutLane ol, long pos, long delay, long now) {
        engine.acked(ol, pos);
        engine.advanced(pipe, ol, pos, delay / Time.MICROSECOND, now);
    }

    private Pipe.OutLane secondLane() {
        Pipe.OutLane ol = new Pipe.OutLane(1, info, true);
        pipe.out().lanes.add(ol);
        return ol;
    }

    /**
     * With lanes an entry's ACK Delay counts from its own lane's newest byte, and the RTT sample is that byte's, taken
     * only when the entry advances the cumulative point past it. Send order A on lane 0 at 0, B on lane 1 at 1 ms, C on
     * lane 0 at 2 ms, path RTT 20 ms. Lane 1 acknowledged first, lane 0 then moves the point to the end: sampled from C.
     */
    @Test
    void anEntryMovingThePointPastItsNewestByteSamplesIt() {
        Pipe.OutLane one = secondLane();
        send(lane, 100, true, 0);
        long b = send(one, 100, true, MS);
        long c = send(lane, 100, true, 2 * MS);
        ack(one, b, 0, 21 * MS);
        assertEquals(0, sampled.size());
        ack(lane, c, 0, 22 * MS);
        assertEquals(1, sampled.size());
        assertEquals(20 * MS, pipe.out().snd.rtt().latest(), "from C");
    }

    /**
     * Lane 0 first: the point stops at B, which lane 1 holds, below C, from whose arrival the entry's delay counts: no
     * RTT sample (from A it would read 22 ms). Lane 1 then moves the point past B: sampled from B.
     */
    @Test
    void anEntryWhoseNewestByteStaysAboveThePointGivesNoSample() {
        Pipe.OutLane one = secondLane();
        send(lane, 100, true, 0);
        long b = send(one, 100, true, MS);
        long c = send(lane, 100, true, 2 * MS);
        ack(lane, c, 0, 22 * MS);
        assertTrue(pipe.out().snd.cum() > 0);
        assertEquals(0, sampled.size());
        ack(one, b, 0, 23 * MS);
        assertEquals(pipe.out().snd.so(), pipe.out().snd.cum());
        assertEquals(1, sampled.size());
        assertEquals(22 * MS, pipe.out().snd.rtt().latest(), "from B");
    }

    @Test
    void theSampleCountsFromTheLastAcknowledgedByte() {
        // Path RTT 20 ms. PIPE_PING at 0, an acknowledgement alone at 20 ms (arriving at 30 ms); the peer
        // acknowledges both at 35 ms, 5 ms after the newest byte arrived, which reaches us at 45 ms.
        send(100, true, 0);
        long end = send(20, false, 20 * MS);
        ack(end, 5 * MS, 45 * MS);
        assertEquals(1, sampled.size());
        assertEquals(25 * MS, pipe.out().snd.rtt().latest(), "45 ms from the PIPE_PING");
    }

    @Test
    void thePingAloneAcknowledgedCountsFromItself() {
        long ping = send(100, true, 0);
        send(20, false, 20 * MS);
        ack(ping, 5 * MS, 25 * MS);
        assertEquals(1, sampled.size());
        assertEquals(25 * MS, pipe.out().snd.rtt().latest());
    }

    @Test
    void aByteOfUnknownSendTimeGivesNoSample() {
        send(100, true, 0);
        long first = send(20, false, 10 * MS);
        send(20, false, 20 * MS);
        ack(first, 5 * MS, 35 * MS);
        assertEquals(0, sampled.size());
    }

    @Test
    void aPromptAckOfTheFirstRecordCanMeasureAShortWrite() throws Exception {
        Session sender = shortRecords(CoreConfig.Role.INITIATOR);
        Session receiver = shortRecords(CoreConfig.Role.RESPONDER);
        try {
            HeldControlTest.pump(sender, receiver);
            var snd = sender.pipes.get(0).out().snd;
            assertEquals(RateEstimator.INITIAL, snd.re().value());
            assertTrue(snd.samples().isEmpty(), () -> snd.samples().toString());
            long delivered = snd.delivered();
            long start = snd.so();
            sender.setNow(50 * MS);
            sender.sendDatagram(null, 0, new byte[8_000]);
            sender.sendDatagram(null, 0, new byte[8_000]);

            var batch = new Batch();
            assertTrue(sender.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 50 * MS));
            assertEquals(2, batch.messageCount());
            int first = Batch.positionBytes(batch.recordSize(0));
            byte[] bytes = BatchFixture.flat(batch);
            sender.writeDone(batch, null, 50 * MS);

            // The first record prompts an ACK. The second is below the byte threshold and waits 25 ms.
            receive(receiver, ByteBuffer.wrap(bytes, 0, first).slice(), 52 * MS);
            assertTrue(receiver.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 52 * MS));
            byte[] prompt = BatchFixture.flat(batch);
            receiver.writeDone(batch, null, 52 * MS);
            receive(receiver, ByteBuffer.wrap(bytes, first, bytes.length - first).slice(), 53 * MS);
            assertFalse(receiver.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 53 * MS));

            receive(sender, ByteBuffer.wrap(prompt), 54 * MS);
            assertEquals(start + first, snd.cum());
            double expected = (start + first - delivered) * 1e9 / (4 * MS);
            assertEquals(expected, snd.re().value());
            assertTrue(snd.re().hasSample());
            assertFalse(snd.re().measured(), "the first sample is application-limited");

            receiver.handleTimeout(78 * MS);
            assertTrue(receiver.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 78 * MS));
            byte[] delayed = BatchFixture.flat(batch);
            receiver.writeDone(batch, null, 78 * MS);
            receive(sender, ByteBuffer.wrap(delayed), 80 * MS);
            assertEquals(start + bytes.length, snd.cum());
            assertEquals(expected, snd.re().value(), "the slower application-limited sample leaves the maximum alone");
        } finally {
            sender.finishClose();
            receiver.finishClose();
        }
    }

    private static Session shortRecords(CoreConfig.Role role) {
        var config = CoreConfig.builder().role(role).transportRole(role).datagrams(true);
        config.local().present |= TransportParams.DATAGRAM;
        config.local().maxDatagramFrameSize = TransportParams.DEFAULT_DATAGRAM_FRAME_CAP;
        var session = new Session(config.build(), 0);
        var limited = new CarrierInfo(Framing.BYTES, false, true, false, true).withMaxRecord(8192);
        session.attachBootstrap(limited, limited);
        return session;
    }

    private static void receive(Session session, ByteBuffer bytes, long now) {
        int size = bytes.remaining();
        assertEquals(size, session.receive(0, 0, new ReadBuf(bytes, null), bytes, 0, size, now));
        assertNull(session.error());
    }

    @Test
    void anAckOfOnlyTheNonElicitingPrefixDoesNotMeasureRate() {
        var write = new WriteHandoff();
        write.addRecord(8_000, false, true);
        long prefix = write.position();
        write.addRecord(8_000, true, true);
        long end = send(lane, write, MS);
        var rate = pipe.out().snd.re();

        ack(prefix, 0, 5 * MS);
        assertEquals(prefix, pipe.out().snd.cum());
        assertFalse(rate.hasSample());
        ack(end, 25 * MS, 31 * MS);
        assertEquals(end, pipe.out().snd.cum());
        assertFalse(rate.hasSample(), "a below-initial application-limited sample is discarded");
        assertEquals(RateEstimator.INITIAL, rate.value());
    }

    @Test
    void anElicitingPrefixWithNoElapsedTimeDoesNotMeasureRate() {
        var write = new WriteHandoff();
        write.addRecord(8_000, true, true);
        long first = write.position();
        write.addRecord(8_000, true, true);
        send(lane, write, MS);
        var rate = pipe.out().snd.re();

        ack(first, 0, MS);
        assertEquals(first, pipe.out().snd.cum());
        assertFalse(rate.hasSample());
        assertEquals(RateEstimator.INITIAL, rate.value());
    }

    @Test void eachPromptPrefixMovesBothClocks() {
        var ps = pipe.out().snd;
        for (int i = 1; i <= 20; i++) {
            var write = new WriteHandoff();
            write.addRecord(998, true, true);
            long prefix = lane.tx.pos() + write.position();
            write.addRecord(998, true, true);
            send(lane, write, i * MS);
            ack(prefix, 0, (i + 1) * MS);
            assertEquals(i * MS, ps.firstSentAt());
            assertEquals((i + 1) * MS, ps.deliveredAt());
            if (i > 1) assertEquals(2_000_000, ps.re().value());
        }
    }

    @Test void anotherWriteCannotProveAQueue() {
        tailQueue(false);
    }

    @Test void anUntimedTailCannotProveAQueue() {
        tailQueue(true);
    }

    private void tailQueue(boolean unknown) {
        ack(send(100, true, 0), 0, MS);
        send(5000, true, MS);
        send(1000, true, 10 * MS);
        // The clock may give different writes the same timestamp.
        long tail = send(100, false, 10 * MS);
        if (unknown) send(100, false, 19 * MS);
        ack(tail, 0, 20 * MS);
        assertEquals(unknown ? MS : 10 * MS, pipe.out().snd.rtt().latest());
        assertFalse(pipe.out().snd.re().measured());
    }
}
