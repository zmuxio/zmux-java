package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.TransportParams;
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
        w.addRecord(size, elicits, false);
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
}
