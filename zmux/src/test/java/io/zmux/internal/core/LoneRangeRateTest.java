package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.TransportParams;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A rise of the propagation delay delays a lone range as much as a queue would: with nothing of the
 * pipe unacknowledged ahead it proves no queue, so its few bytes over the idle time before it do not
 * replace R_p, nor do a few control bytes ahead. The same delay behind a deep backlog is queue-proven,
 * but a sample over more than twice that delay tells only that the pipe is at least as fast.
 */
class LoneRangeRateTest {
    private static final long MS = Time.MILLISECOND;
    private final CarrierInfo info = new CarrierInfo(Framing.BYTES, false, false, false, true);
    private final Pipe pipe = new Pipe(0, null, new Pipe.OutDir(info), null, null);
    private final Pipe.OutLane lane = pipe.out().lanes.getFirst();
    private final AckEngine engine;
    private long end;
    /** From the last acknowledged range to each range. */
    private long pause;

    LoneRangeRateTest() {
        TransportParams none = new TransportParams();
        Pacer pacer = new Pacer(CoreConfig.defaults(), 65536, AckEngine.peerDelay(none), null, true);
        engine = new AckEngine(none, none, List.of(pipe), pacer, new AckEngine.Port() {
            @Override public void activity() { }
            @Override public void rttSampled(Pipe pipe, long min) { }
            @Override public void advanced(Pipe p, Pipe.OutLane ol, boolean cum) { }
            @Override public boolean quiet() { return false; }
        });
    }

    /** Acknowledges n bytes sent at sent, at now, in an application-limited bubble. */
    @SuppressWarnings("unchecked") // the field's declared type
    private void ack(long sent, long now, long n, long backlog) throws Exception {
        AckEngine.Send ps = pipe.out().snd;
        long start = end;
        end += n;
        Poke.set(ps, "so", end);
        ps.samples().add(new Pipe.Sample(end, sent, start, now - 100 * MS, sent - pause, 0, true, backlog, false));
        Poke.set(ps, "deliveredAt", now - 100 * MS);
        lane.segs.add(start, end, start);
        engine.acked(lane, end);
        engine.advanced(pipe, lane, end, 0, now);
    }

    @Test
    void aSmallBacklogAfterADelayRiseIsNotQueueProven() throws Exception {
        ack(0, 50 * MS, 3000, 0); // min_rtt 50 ms
        double before = pipe.out().snd.re().value();
        long at = Time.SECOND;
        // Alone, then behind a few unacknowledged bytes (a PIPE_PING ahead): neither backlog
        // explains a 400 ms delay at R_p.
        for (long ahead : new long[] {0, 36}) {
            for (int i = 0; i < 20; i++) {
                ack(at, at + 400 * MS, 36, ahead);
                at += Time.SECOND;
            }
            assertEquals(before, pipe.out().snd.re().value(), "backlog " + ahead + " replaced R_p");
        }
        for (int i = 0; i < 20; i++) {
            ack(at, at + 400 * MS, 3000, 1 << 20);
            at += 100 * MS;
        }
        assertEquals(3e4, pipe.out().snd.re().value(), "a backlog behind the same delay is queue-proven");
    }

    @Test
    void aQueueForLessThanHalfTheIntervalIsNoRate() throws Exception {
        ack(0, MS / 10, 3000, 0); // min_rtt 100 us
        double before = pipe.out().snd.re().value();
        ack(Time.SECOND, Time.SECOND + 40 * MS, 100, 1 << 20); // of 100 ms
        assertEquals(before, pipe.out().snd.re().value(), "an ACK held back replaced R_p");
        pause = Time.SECOND;
        long at = 2 * Time.SECOND;
        for (int i = 0; i < 20; i++) {
            ack(at, at + 10 * MS, 100, 1 << 20);
            at += Time.SECOND;
        }
        assertEquals(before, pipe.out().snd.re().value(), "a pause replaced R_p");
        ack(at, at + 10 * MS, 4 << 20, 1 << 20);
        assertEquals(4 << 20, pipe.out().snd.re().value(), "carried in spite of the pause");
        pause = 0;
        for (int i = 0; i < 20; i++) {
            at += Time.SECOND;
            ack(at, at + 60 * MS, 3000, 1 << 20);
        }
        assertEquals(3e4, pipe.out().snd.re().value(), "queue-proven");
    }
}
