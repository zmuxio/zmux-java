package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.TransportParams;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * While the limiter holds stream data, control still passes. A few control bytes acknowledged after the peer's ACK
 * Delay are no measure of the path and leave R_p alone even once the older maximum aged out; behind stream data in
 * flight they still measure it.
 */
class HeldControlRateTest {
    private static final long CHUNK = 16 << 10;
    private static final long DELAY = 25 * Time.MILLISECOND;
    private static final long START = Time.MILLISECOND / 4;
    private final Pipe pipe = new Pipe(0, null, new Pipe.OutDir(new CarrierInfo(Framing.BYTES, false, false, false, true)), null, null);
    private final Pipe.OutLane lane = pipe.out().lanes.getFirst();
    private final RateEstimator rate = pipe.out().snd.re();
    private final AckEngine engine;
    private final double peak;

    HeldControlRateTest() {
        TransportParams none = new TransportParams();
        Pacer pacer = new Pacer(CoreConfig.defaults(), 65536, AckEngine.peerDelay(none), null, true);
        engine = new AckEngine(none, none, List.of(pipe), pacer, new AckEngine.Port() {
            @Override public void activity() { }
            @Override public void rttSampled(Pipe pipe, long min) { }
            @Override public void advanced(Pipe p, Pipe.OutLane ol, boolean cum) { }
            @Override public boolean quiet() { return false; }
        });
        long sent = send(CHUNK, true, 0);
        ack(START);
        peak = rate.value();
        assertEquals(sent * 4000.0, peak);
        // Chunks acknowledged within one clock tick give no sample, but end round trips: the peak leaves the window.
        for (int i = 0; i < 12; i++) {
            send(CHUNK, true, START);
            ack(START);
        }
        assertEquals(peak, rate.value());
    }

    /** Sends one record of n bytes; returns the bytes it takes on the carrier. */
    private long send(long n, boolean data, long at) {
        long start = lane.tx.pos();
        var w = new WriteHandoff();
        if (data) {
            w.addFrame(FrameDesc.stream(1, 0, n, false));
            w.addPaced(n);
        }
        w.addRecord((int) n, true, false);
        Poke.set(lane.tx, "pos", start + w.position());
        engine.onSent(pipe, lane, start, w, at, 0);
        rate.blocked(); // more data waits for the limiter
        return w.position();
    }

    private void ack(long at) {
        engine.acked(lane, lane.tx.pos());
        engine.advanced(pipe, lane, lane.tx.pos(), 0, at);
    }

    @Test
    void controlAloneLeavesTheRate() {
        send(23, false, START);
        send(20, false, START); // behind control only
        ack(START + DELAY);
        assertEquals(peak, rate.value());
    }

    @Test
    void controlBehindDataMeasuresThePath() {
        long sent = send(CHUNK, true, START) + send(23, false, START);
        ack(START + DELAY);
        assertEquals(sent * 40.0, rate.value());
    }
}
