package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Lane spreading and lane 0's stop of data directions. */
@Timeout(60)
class LaneSpreadTest {
    private static final int MB = 1 << 20;

    /** A session whose pipe 0 may open lanes up to limit, none open yet. */
    private static Session session(int limit) {
        Session s = new Session(CoreConfig.defaults(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, false, true, false);
        s.pipes().attachBootstrap(info, info);
        Poke.set(s, "peerSeen", true); Poke.set(s, "paramsWritten", true); Poke.set(s, "established", true); Poke.set(s, "state", SessionState.ACTIVE);
        s.peer().maxLanes = limit; s.peer().maxStreamDataBidiRemote = 8L * MB;
        s.streams.peerLimits(16, 0); s.conn.sendLimit(64L * MB);
        Poke.set(s, "feat", new Features(false, false, false, false, false, false, true, false, true, true, false, false, false, false, false));
        Pipe p = s.pipes.get(0);
        Poke.set(p.out().lo, "offered", true);
        Poke.set(p.out().lane(0).tx, "tpSent", true);
        return s;
    }

    private static Stream stream(Session s) throws Exception {
        Stream st = s.streams.openStream(true);
        s.streams.setPriority(st, 3, true);
        return st;
    }

    /** One batch of ol's writer, put out on ol. */
    private static void write(Session s, Pipe p, Pipe.OutLane ol) {
        Batch b = new Batch(); RecordWriter w = new RecordWriter();
        w.init(b, Framing.BYTES, 65536, 65536);
        try {
            s.tx.writeData(w, p, ol, null);
            w.end();
            if (b.n() != 0) s.tx.afterBatch(w, p, ol);
        } finally { b.discard(); }
    }

    /** The driver: opens a requested lane at once; the peer acknowledges everything written. */
    private static void drive(Session s, Pipe p) {
        if (p.out().lo.requested()) {
            long n = s.lanes.opened(p.id, p.out().lane(0).st.info());
            if (n > 0) {
                // Its PIPE_LANE record is not part of this test: the peer acknowledges it, confirming the lane.
                Pipe.OutLane l = p.out().lane(n);
                Poke.set(l.st, "laneFirst", false);
                Poke.set(l.ack, "acked", 1L);
                s.lanes.acked(p, l);
            }
        }
        for (Pipe.OutLane l : p.out().lanes) {
            if (l.tx.pos() == 0) continue;
            Poke.set(l.ack, "acked", l.tx.pos());
            s.lanes.acked(p, l);
        }
    }

    private static List<Integer> dataLaneBindings(Pipe p) {
        var counts = new ArrayList<Integer>();
        for (int i = 1; i < p.out().lanes.size(); i++) {
            var l = p.out().lanes.get(i);
            if (l.st.confirmed()) counts.add(l.bound.size());
        }
        return counts;
    }

    /** Six 1 MB directions start together, peer limit 3, no lane open: all lanes open and they spread evenly. */
    @Test void sixDirectionsSpreadOverTheDataLanes() throws Exception {
        spread(64 << 10);
    }

    /**
     * The same with small writes, so one batch of a lane assembles several directions: the ones placed earlier in
     * that batch count as bound to it when the next is placed.
     */
    @Test void directionsAssembledInOneBatchCountAsBound() throws Exception {
        spread(4 << 10);
    }

    private static void spread(int chunk) throws Exception {
        Session s = session(3);
        Pipe p = s.pipes.get(0);
        var streams = new ArrayList<Stream>();
        long[] left = new long[6];
        for (int i = 0; i < 6; i++) {
            streams.add(stream(s));
            left[i] = MB;
        }
        int worst = 0;
        for (int round = 0; round < 10_000; round++) {
            boolean pending = false;
            for (int i = 0; i < 6; i++) {
                if (left[i] == 0) continue;
                int n = s.send.write(streams.get(i), ByteBuffer.allocate((int) Math.min(left[i], chunk)), false);
                left[i] -= n;
                if (left[i] == 0) s.send.write(streams.get(i), ByteBuffer.allocate(0), true);
                pending = true;
            }
            for (Pipe.OutLane l : new ArrayList<>(p.out().lanes)) if (l.lane == 0 || l.st.confirmed()) write(s, p, l);
            var counts = dataLaneBindings(p);
            if (!counts.isEmpty()) worst = Math.max(worst, counts.stream().max(Integer::compare).get() - counts.stream().min(Integer::compare).get());
            drive(s, p);
            boolean done = !pending;
            for (Stream st : streams) done &= st.snd.finSent();
            if (done) break;
        }
        assertEquals(3, p.out().lanes.size(), "the lanes were not all opened");
        assertTrue(worst <= 1, "data lane bindings differed by " + worst);
        for (Stream st : streams) {
            assertTrue(st.snd.finSent(), "not delivered whole");
            assertEquals(MB, st.snd.sent(), "bytes sent");
        }
        for (Pipe.OutLane l : p.out().lanes) assertTrue(l.bound.isEmpty(), "a binding remained on lane " + l.lane);
        for (Stream st : streams) assertNull(p.out().boundLane(st));
    }

    /** Lane 0 keeps writing a data direction while there is no data lane, and stops once one is confirmed. */
    @Test void lane0StopsADataDirectionOnceADataLaneIsConfirmed() throws Exception {
        Session s = session(3);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane lane0 = p.out().lane(0);
        Stream st = stream(s);
        s.send.write(st, ByteBuffer.allocate(64 << 10), false);
        write(s, p, lane0);
        assertSame(lane0, p.out().boundLane(st), "lane 0 carries it while there is no data lane");
        s.send.write(st, ByteBuffer.allocate(64 << 10), false);
        long before = st.snd.sent();
        write(s, p, lane0);
        assertTrue(st.snd.sent() > before, "lane 0 stopped before a data lane existed");
        // A data lane opens; it is not confirmed yet: lane 0 still writes.
        Poke.set(lane0.ack, "acked", 1L);
        s.lanes.want(p);
        long n = s.lanes.opened(p.id, lane0.st.info());
        Pipe.OutLane l1 = p.out().lane(n);
        Poke.set(l1.st, "laneFirst", false);
        before = st.snd.sent();
        write(s, p, lane0);
        assertTrue(st.snd.sent() > before, "lane 0 stopped for an unconfirmed lane");
        // Confirmed: lane 0 gives it no more room, nor does it count as pending there.
        Poke.set(l1.ack, "acked", 1L);
        s.lanes.acked(p, l1);
        s.send.write(st, ByteBuffer.allocate(64 << 10), false);
        before = st.snd.sent();
        assertFalse(s.tx.dataPendingOn(p, lane0), "pending on lane 0");
        write(s, p, lane0);
        assertEquals(before, st.snd.sent(), "lane 0 kept writing a direction a data lane can take");
        // Lane 0's acknowledgement of its last batch ends the binding: the data lane takes it.
        Poke.set(lane0.ack, "acked", lane0.tx.pos());
        s.lanes.acked(p, lane0);
        assertNull(p.out().boundLane(st));
        assertSame(l1, s.lanes.laneFor(p, st));
        write(s, p, l1);
        assertTrue(st.snd.sent() > before, "the data lane did not take it");
        assertSame(l1, p.out().boundLane(st));
    }

    /** A data lane l1 confirmed and carrying one direction; returns it. */
    private static Pipe.OutLane busyDataLane(Session s, Pipe p) throws Exception {
        Pipe.OutLane lane0 = p.out().lane(0);
        Poke.set(lane0.ack, "acked", 1L);
        s.lanes.want(p);
        Pipe.OutLane l1 = p.out().lane(s.lanes.opened(p.id, lane0.st.info()));
        Poke.set(l1.st, "laneFirst", false);
        Poke.set(l1.ack, "acked", 1L);
        s.lanes.acked(p, l1);
        Stream a = stream(s);
        s.send.write(a, ByteBuffer.allocate(64 << 10), false);
        write(s, p, l1);
        assertSame(l1, p.out().boundLane(a));
        return l1;
    }

    /** A new direction waits for the data lane that is coming rather than share a busy one. */
    @Test void aNewDirectionWaitsForAComingLane() throws Exception {
        Session s = session(3);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l1 = busyDataLane(s, p);
        Stream b = stream(s);
        s.send.write(b, ByteBuffer.allocate(4 << 10), false);
        assertTrue(s.lanes.laneComing(p));
        assertFalse(s.lanes.writesOn(p, b, l1));
        write(s, p, l1);
        assertEquals(0, b.snd.sent(), "a busy lane took a direction while another lane was coming");
        // No lane can come (the peer's limit is reached): the busy lane shares.
        Session full = session(2);
        Pipe q = full.pipes.get(0);
        Pipe.OutLane m1 = busyDataLane(full, q);
        Stream c = stream(full);
        full.send.write(c, ByteBuffer.allocate(4 << 10), false);
        assertFalse(full.lanes.laneComing(q));
        write(full, q, m1);
        assertTrue(c.snd.sent() > 0, "a direction waited for a lane that cannot come");
    }
}
