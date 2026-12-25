package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.TransportParams;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Time with nothing in flight takes no round-trip sample, so it is no reason to measure the base again. */
class LimiterIdleTest {
    private static final long MS = Time.MILLISECOND, CHUNK = 16 << 10;
    private final Pipe pipe = new Pipe(0, null, new Pipe.OutDir(new CarrierInfo(Framing.BYTES, false, false, false, false)), null, null);
    private final Pipe.OutLane lane = pipe.out().lanes.getFirst();
    private final Pacer pacer;
    private final AckEngine engine;

    LimiterIdleTest() {
        var none = new TransportParams();
        pacer = new Pacer(CoreConfig.defaults(), 65536, AckEngine.peerDelay(none), new Pacer.Port() {
            @Override public void wakeAllWriters() { }
            @Override public void wakePipe(Pipe p) { }
        }, true);
        engine = new AckEngine(none, none, List.of(pipe), pacer, new AckEngine.Port() {
            @Override public void activity() { }
            @Override public void rttSampled(Pipe pipe, long min) { }
            @Override public void advanced(Pipe p, Pipe.OutLane ol, boolean cum) { }
            @Override public boolean quiet() { return false; }
        });
    }

    private void send(long at) {
        long start = lane.tx.pos();
        var w = new WriteHandoff();
        w.addFrame(FrameDesc.stream(1, 0, CHUNK, false));
        w.addPaced(CHUNK);
        w.addRecord((int) CHUNK, true, false);
        Poke.set(lane.tx, "pos", start + w.position());
        engine.onSent(pipe, lane, start, w, at);
        pipe.out().snd.re().blocked(); // more data waits
    }

    private void ack(long at) {
        engine.acked(lane, lane.tx.pos());
        engine.advanced(pipe, lane, lane.tx.pos(), 0, at);
    }

    private Object mode() { return Poke.get(Poke.get(pipe.out().pace, "lim"), "mode"); }

    @Test
    void aPauseStartsNoProbe() {
        assertTrue(pacer.room(pipe, 0) > 0);
        long now = 0;
        for (int i = 0; i < 20; i++) {
            send(now);
            now += 10 * MS;
            ack(now);
        }
        assertEquals(Limiter.CRUISE, mode());
        now += 15 * Time.SECOND;
        send(now);
        ack(now + 10 * MS);
        assertEquals(Limiter.CRUISE, mode(), "after the pause");
        // Only a queue that stays above the base is one.
        for (int i = 0; i < 110 && !Integer.valueOf(Limiter.PROBE).equals(mode()); i++) {
            send(now);
            now += 100 * MS;
            ack(now);
        }
        assertEquals(Limiter.PROBE, mode(), "after a raised round trip");
    }

    /** The first data finds one quantum, however long control traffic alone went before it. */
    @Test void controlTrafficDoesNotFillTheBucket() {
        var params = new Limiter.Params(25 * Time.MILLISECOND, 65536, 25 * Time.MILLISECOND, 16384);
        long srtt = 50 * Time.MILLISECOND;
        Limiter l = new Limiter(0);
        l.settle(0, 100, 0, 1e6, srtt, params);
        assertEquals(32768, l.room(10 * Time.SECOND, 0, 1e6, srtt, params));
        l.settle(10 * Time.SECOND, 32770, 32770, 1e6, srtt, params);
        assertEquals(65536, l.room(20 * Time.SECOND, 0, 1e6, srtt, params), "after data, idle time accrues up to two quanta");
    }
}
