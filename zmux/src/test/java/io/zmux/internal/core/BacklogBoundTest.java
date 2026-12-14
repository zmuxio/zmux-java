package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The carrier capability contract: a carrier that reports its unsent bytes but has no low-water mark is not paced
 * by the limiter; the core hands it at most the mark beyond what it holds, holds it while full until a re-check
 * 1 to 20 ms later, and a lower count lifts the hold at once.
 */
class BacklogBoundTest {
    private static final long MS = Time.MILLISECOND;

    @Test void aMeasuredZeroRttSetsTheLimiterCap() {
        var config = CoreConfig.builder().latencyBudget(10 * MS).spreadChunk(4096).build();
        var pacer = new Pacer(config, 64 << 10, 25 * MS, null, true);
        var info = new CarrierInfo(Framing.BYTES, false, false, false, false);
        var pipe = new Pipe(0, null, new Pipe.OutDir(info), null, null);
        var send = pipe.out().snd;
        Poke.set(send, "elicitEnd", 256L << 10);
        long now = Time.SECOND;
        assertTrue(pacer.room(pipe, now) > 0, "the initial 333 ms estimate allows more in flight");
        send.rtt().update(0, 0, 0, now, false);
        assertEquals(0, pacer.room(pipe, now), "the zero RTT sample limits bytes in flight");
    }

    @Test void aBacklogBoundCarrierIsHeldAtTheMark() {
        List<Long> woken = new ArrayList<>();
        var pacer = new Pacer(CoreConfig.defaults(), 64 << 10, 25 * MS, new Pacer.Port() {
            @Override public void wakeAllWriters() {}
            @Override public void wakePipe(Pipe p) { woken.add(p.id); }
        }, true);
        var info = new CarrierInfo(Framing.BYTES, false, false, false, false);
        var pipe = new Pipe(1, null, new Pipe.OutDir(info), null, null);
        long now = Time.SECOND;
        assertTrue(Pacer.paced(pipe), "a carrier without capabilities is paced");
        Pipe.OutLane lane = pipe.out().lanes.getFirst();

        Poke.set(lane.tx, "unsent", 1000L);
        pacer.backlogReported(pipe, now);
        assertFalse(Pacer.paced(pipe), "a backlog-bound carrier is paced");
        long mark = Pacer.lowWaterMark(pipe);
        assertEquals(mark - 1000, pacer.room(pipe, now));

        Poke.set(lane.tx, "unsent", mark + 1);
        assertEquals(0, pacer.room(pipe, now));
        assertTrue(Pacer.held(pipe), "a full carrier is not held");
        long at = pacer.deadline(true);
        assertTrue(at >= now + MS && at <= now + 20 * MS, "re-check " + (at - now));

        // A lower count lifts the hold before the re-check.
        Poke.set(lane.tx, "unsent", 0L);
        pacer.backlogReported(pipe, now);
        assertFalse(Pacer.held(pipe), "a drained carrier stays held");
        assertEquals(List.of(1L), woken);

        // A re-check that finds the carrier full again holds it again; its expiry wakes the writer.
        Poke.set(lane.tx, "unsent", mark);
        assertEquals(0, pacer.room(pipe, now));
        at = pacer.deadline(true);
        pacer.onTimeout(at);
        assertFalse(Pacer.held(pipe), "the re-check left the pipe held");
        assertEquals(List.of(1L, 1L), woken);
    }

    /** Without pipe acknowledgement there is no limiter, but the bound of a backlog-bound carrier holds all the same. */
    @Test void theBoundHoldsWithoutPipeAcknowledgement() {
        var pacer = new Pacer(CoreConfig.defaults(), 64 << 10, 25 * MS, new Pacer.Port() {
            @Override public void wakeAllWriters() {}
            @Override public void wakePipe(Pipe p) {}
        }, false);
        var info = new CarrierInfo(Framing.BYTES, false, false, false, false);
        var pipe = new Pipe(1, null, new Pipe.OutDir(info), null, null);
        long now = Time.SECOND;
        assertEquals(-1, pacer.room(pipe, now), "a carrier without capabilities is left unbounded");
        Pipe.OutLane lane = pipe.out().lanes.getFirst();
        Poke.set(lane.tx, "unsent", 1000L);
        pacer.backlogReported(pipe, now);
        assertEquals(Pacer.lowWaterMark(pipe) - 1000, pacer.room(pipe, now));
    }

    /** Without pipe acknowledgement no event creates a limiter: a QX_PING sample neither paces nor holds the pipe. */
    @Test void withoutPipeAcknowledgementThereIsNoLimiter() {
        var pacer = new Pacer(CoreConfig.defaults(), 64 << 10, 25 * MS, new Pacer.Port() {
            @Override public void wakeAllWriters() {}
            @Override public void wakePipe(Pipe p) {}
        }, false);
        var info = new CarrierInfo(Framing.BYTES, false, false, false, false);
        var pipe = new Pipe(0, null, new Pipe.OutDir(info), null, null);
        pacer.onPing(pipe, 200 * MS, Time.SECOND);
        assertEquals(-1, pacer.room(pipe, Time.SECOND));
        assertFalse(Pacer.held(pipe), "a QX_PING held a pipe without pipe acknowledgement");
        assertNull(pipe.out().pace.lim(), "a limiter without pipe acknowledgement");
    }

    @Test void aLowWaterCarrierBoundsItself() {
        var pacer = new Pacer(CoreConfig.defaults(), 64 << 10, 25 * MS, new Pacer.Port() {
            @Override public void wakeAllWriters() {}
            @Override public void wakePipe(Pipe p) {}
        }, true);
        var info = new CarrierInfo(Framing.BYTES, false, false, false, true);
        var pipe = new Pipe(1, null, new Pipe.OutDir(info), null, null);
        assertFalse(Pacer.paced(pipe));
        assertEquals(-1, pacer.room(pipe, Time.SECOND));
    }
}
