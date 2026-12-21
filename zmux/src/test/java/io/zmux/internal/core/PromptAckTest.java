package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.TransportParams;
import java.util.List;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

/**
 * An ack-eliciting record on an inbound pipe without a PIPE_ACK during the preceding
 * zmux_max_ack_delay is acknowledged at once, a bulk transfer is not acknowledged more often for it, unreported
 * positions ride along with credit frames, and the limiter's release time stays where the hold set it.
 */
class PromptAckTest {
    private static final long MS = Time.MILLISECOND;
    private static final long DELAY = 25 * MS; // default zmux_max_ack_delay
    private final CarrierInfo info = new CarrierInfo(Framing.BYTES, false, false, false, true);
    private final Pipe.InLane lane = new Pipe.InLane(0, false, false);
    private final Pipe pipe = new Pipe(0, new Pipe.InDir(lane), new Pipe.OutDir(info), null, null);
    private final AckEngine engine;
    private long pos;

    PromptAckTest() {
        TransportParams none = new TransportParams();
        List<Pipe> pipes = List.of(pipe);
        Pacer pacer = new Pacer(CoreConfig.defaults(), 65536, AckEngine.peerDelay(none), null, true);
        engine = new AckEngine(none, none, pipes, pacer, new AckEngine.Port() {
            @Override public void activity() { }
            @Override public void rttSampled(Pipe pipe, long min) { }
            @Override public void advanced(Pipe p, Pipe.OutLane ol, boolean cum) { }
            @Override public boolean quiet() { return false; }
        });
    }

    /** A processed ack-eliciting record of n bytes; true when a PIPE_ACK is now due. */
    private boolean record(long n, long now) throws Exception {
        pos += n;
        Poke.set(lane.rx, "pos", pos);
        Poke.set(lane.rx, "posAt", now);
        return engine.onRecord(pipe, lane, n, true, false, now);
    }

    private static RecordWriter writer() {
        RecordWriter w = new RecordWriter();
        w.init(new Batch(), Framing.BYTES, 16382, 1 << 16);
        return w;
    }

    @Test void anIsolatedRecordIsAcknowledgedAtOnce() throws Exception {
        long t = Time.SECOND;
        assertTrue(record(100, t), "no PIPE_ACK sent yet");
        assertTrue(engine.snapshot(writer(), t));
        assertFalse(engine.due(t));
        long later = t + DELAY;
        assertTrue(record(100, later), "quiet for zmux_max_ack_delay");
        engine.write(writer(), later, false);
        assertFalse(engine.due(later), "the snapshot settled the prompt acknowledgement");
    }

    @Test void aBulkTransferIsNotAcknowledgedMoreOften() throws Exception {
        long t = Time.SECOND;
        assertTrue(record(1000, t));
        assertTrue(engine.snapshot(writer(), t));
        // Records every 100 us below the 64 KiB threshold: due only at the threshold, as before.
        long now = t;
        int acks = 0;
        for (int i = 0; i < 640; i++) {
            now += 100 * Time.MICROSECOND;
            if (record(1024, now)) {
                acks++;
                assertTrue(lane.ack.elicit() >= 65536, "due only at the threshold");
                assertTrue(engine.snapshot(writer(), now));
            }
        }
        assertEquals(10, acks);
    }

    @Test void unreportedPositionsRideAlongWithCredit() throws Exception {
        long t = Time.SECOND;
        record(100, t);
        engine.snapshot(writer(), t);
        record(100, t + MS);
        assertFalse(engine.due(t + MS));
        engine.write(writer(), t + MS, false);
        assertEquals(100, lane.ack.reported(), "no credit frame: nothing written");
        engine.write(writer(), t + MS, true);
        assertEquals(200, lane.ack.reported(), "written with the credit frame");
        engine.write(writer(), t + MS, true);
        assertEquals(200, lane.ack.reported());
    }

    @Test void theAckDeadlineIsIndexedAtEqualityAndRemovedOnRetirement() throws Exception {
        long start = Time.SECOND;
        assertTrue(record(100, start));
        assertTrue(engine.snapshot(writer(), start));
        long at = start + MS;
        assertFalse(record(100, at));
        assertEquals(at + DELAY, engine.deadline());
        assertFalse(engine.onTimeout(at + DELAY - 1));
        assertTrue(engine.onTimeout(at + DELAY));
        assertEquals(Time.NEVER, engine.deadline());
        assertEquals(at + DELAY, engine.release());
        engine.pipeRetired(pipe);
        assertEquals(Time.NEVER, engine.release());
    }

    @Test void theReleaseTimeDoesNotMoveWithEvents() throws Exception {
        Limiter.Params pp = new Limiter.Params(100 * Time.MICROSECOND, 64 << 10, DELAY, 16 << 10);
        long now = Time.SECOND;
        RateEstimator est = new RateEstimator();
        Poke.set(est, "blockedNow", true);
        est.sample(1.25e9, false, 0, false, now); // 10 Gbit/s
        Poke.set(est, "blockedNow", false);
        Limiter l = new Limiter(now);
        Poke.set(l, "mode", Limiter.CRUISE);
        Poke.set(l, "phaseSince", now);
        long srtt = 10 * MS;
        Poke.set(l, "baseD", srtt);
        Poke.set(l, "baseHas", true);
        long at = now + 30 * MS;
        long room = l.room(at, 0, est.value(), srtt, pp);
        assertTrue(room > 0);
        l.settle(at, room, room, est.value(), srtt, pp);
        l.refresh(at, 0, est.value(), srtt, pp);
        assertTrue(l.held());
        long release = l.release();
        assertEquals(at + Limiter.GRANULARITY, release, "no earlier than G after the hold began");
        // Events every 100 us before the release refresh the hold; the release time stays.
        for (long e = at + 100 * Time.MICROSECOND; e < release; e += 100 * Time.MICROSECOND) {
            l.refresh(e, 0, est.value(), srtt, pp);
            if (!l.held()) break;
            assertEquals(release, l.release(), "at " + (e - at));
        }
    }

    @Test void controlSpendsOnlySurplus() {
        var params = new Limiter.Params(10 * MS, 65536, DELAY, 16384);
        var limiter = new Limiter(0);
        var w = new RecordWriter();
        // Two control records leave 100 bytes. A mixed write leaves one admission byte.
        charge(limiter, params, w, 16332, 0);
        charge(limiter, params, w, 16332, 0);
        assertEquals(100, limiter.bucket(0, 1_000_000, MS, params));
        charge(limiter, params, w, 200, 80);
        assertEquals(1, limiter.bucket(0, 1_000_000, MS, params));
        assertTrue(limiter.room(0, 0, 1_000_000, MS, params) > 0);
        // The next STREAM costs 97 payload, two header and two Size bytes.
        charge(limiter, params, w, 200, 97);
        assertEquals(-100, limiter.bucket(0, 1_000_000, MS, params));
        for (int i = 0; i < 128; i++) charge(limiter, params, w, 200, 0);
        assertEquals(-100, limiter.bucket(0, 1_000_000, MS, params));
        assertEquals(0, limiter.room(0, 0, 1_000_000, MS, params));
        assertTrue(limiter.room(MS, 0, 1_000_000, MS, params) > 0);
    }

    private static void charge(Limiter limiter, Limiter.Params params, RecordWriter w, int control, int data) {
        w.init(new Batch(), Framing.BYTES, 16382, Session.DEFAULT_BATCH);
        assertTrue(w.frame(control, false, buf -> buf.put(new byte[control])));
        if (data > 0) assertTrue(w.stream(0, 0, ByteBuffer.allocate(data), Pin.NONE, false, true));
        w.end();
        var write = w.firstWrite();
        limiter.settle(0, write.position(), write.paced(), 1_000_000, MS, params);
    }

    @Test void aRecordDatagramCopyPaysForItsFrameAndSize() {
        var w = writer();
        assertTrue(w.frame(1, false, buf -> buf.put((byte) 0)));
        assertTrue(w.datagram(new byte[98], -1, null, null, null, null));
        w.end();
        assertEquals(101, w.firstWrite().paced(), "Size, type and 98 bytes");
    }

    @Test void pacingFiresTheDueKeyAndCancelsARetiredDirection() {
        var turns = new java.util.ArrayList<Long>();
        var pacer = new Pacer(CoreConfig.defaults(), 64 << 10, DELAY, new Pacer.Port() {
            @Override public void wakeAllWriters() {}
            @Override public void wakePipe(Pipe p) { turns.add(p.id); }
        }, true);
        var info = new CarrierInfo(Framing.BYTES, false, false, false, false);
        var first = new Pipe(1, null, new Pipe.OutDir(info), null, null);
        var second = new Pipe(2, null, new Pipe.OutDir(info), null, null);
        arm(pacer, first, 0);
        long at = pacer.deadline(true);
        assertTrue(at > 0 && at < Time.NEVER);
        arm(pacer, second, at);
        assertEquals(at, pacer.deadline(true));
        assertEquals(Time.NEVER, pacer.deadline(false));
        pacer.onTimeout(at - 1);
        assertTrue(turns.isEmpty());
        pacer.onTimeout(at);
        assertEquals(List.of(1L), turns);
        assertTrue(Pacer.held(second));
        second.out().fail();
        assertEquals(Time.NEVER, pacer.deadline(true));
    }

    private static void arm(Pacer pacer, Pipe pipe, long now) {
        long room = pacer.room(pipe, now);
        assertTrue(room > 0);
        long bytes = room + (64 << 10);
        pacer.onSent(pipe, bytes, bytes, now);
        assertTrue(Pacer.held(pipe));
    }
}
