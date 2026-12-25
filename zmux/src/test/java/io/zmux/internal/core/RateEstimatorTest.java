package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

/** The windowed maximum of R_p, with explicit times and rounds. */
class RateEstimatorTest {
    private static final double FAST = 5e6, SLOW = 3e4;
    private static final long S = Time.SECOND;

    /** A bottleneck (queue-proven) sample. */
    private static double proven(RateEstimator e, double rate, long now) {
        return e.sample(rate, false, e.blockEpoch(), true, now);
    }

    /** A few bytes acknowledged late lower the estimate, but not to a rate that would hold the next chunk for seconds. */
    @Test void aTinyRangeUnderInflatedDelayStillPacesAChunkPerDelay() {
        var rtt = new RttEstimator();
        for (long sample : new long[] {1, 40, 40, 40, 40, 40, 40}) rtt.update(sample * Time.MILLISECOND, 0, 0, 0, false);
        assertTrue(rtt.inflated());
        var rate = new RateEstimator();
        proven(rate, 50e6, 0);
        long delay = 40 * Time.MILLISECOND;
        var tiny = new Pipe.Sample(28, 0, 0, 0, 0, rate.blockEpoch(), true, 0, false, 28, 0, 0, 0, 0, true, 0, 0, false);
        assertEquals(0, rate.acknowledge(700, tiny, false, rtt, delay, true, delay));
        assertEquals(CoreConfig.DEFAULT_SPREAD_CHUNK * 1e9 / delay, rate.value());
        assertEquals(0, rate.acknowledge(1000, tiny, false, rtt, 2 * delay, true, delay));
        assertEquals(CoreConfig.DEFAULT_SPREAD_CHUNK * 1e9 / (2 * delay), rate.value(), "a longer delay lowers it further");
        assertEquals(1e6, rate.acknowledge(1e6, tiny, true, rtt, delay, true, delay));
        assertEquals(1e6, rate.value(), "a bottleneck sample raises it again");
    }

    @Test void idleLaneDoesNotSuppressTheBusyPipesBottleneckSample() throws Exception {
        Session s = HeldControlTest.session(CoreConfig.Role.INITIATOR);
        Session peer = HeldControlTest.session(CoreConfig.Role.RESPONDER);
        HeldControlTest.pump(s, peer);
        CloseWaitSimTest.lane(s, peer);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane data = p.out().lane(1);
        Stream st = s.streams.openStream(true);
        s.streams.setPriority(st, 3, true);
        assertEquals(64 << 10, s.send.write(st, ByteBuffer.allocate(64 << 10), false));
        var ack = (AckEngine) Poke.get(s, "ack");
        // Cover any handshake bytes on lane 0 so that lane 1 can advance the cumulative point.
        Pipe.OutLane control = p.out().lane(0);
        ack.acked(control, control.tx.pos());
        ack.advanced(p, control, control.tx.pos(), 0, s.now());
        var batch = new Batch();
        // The first ACK clears the initial bubble. The second must measure the busy pipe.
        for (int round = 0; round < 2; round++) {
            assertTrue(s.pollTransmit(p.id, data.lane, batch, 8192, s.now()));
            s.writeDone(batch, null, s.now());
            assertTrue(s.tx.dataPendingOn(p, data));
            assertFalse(s.pollTransmit(p.id, 0, batch, 8192, s.now()));
            s.setNow(s.now() + Time.MILLISECOND);
            ack.acked(data, data.tx.pos());
            ack.advanced(p, data, data.tx.pos(), 0, s.now());
            assertEquals(p.out().snd.so(), p.out().snd.cum());
        }
        assertTrue(p.out().snd.re().measured(), "the idle lane suppressed the data lane's sample");
    }

    @Test void backlogOnAnotherPipeLeavesTheIdlePipeApplicationLimited() throws Exception {
        Session s = CounterSemanticsTest.established();
        Pipe a = PipeTargetTest.appendOut(s, true, Attach.OUT_ACTIVE, Attach.IN_OPEN);
        Pipe b = s.pipes.get(0);
        s.setPolicy(CoreConfig.Policy.SESSION_AFFINITY);
        a.mp().rtt().update(10 * Time.MILLISECOND, 0, 0, s.now(), false);
        b.mp().rtt().update(Time.MILLISECOND, 0, 0, s.now(), false);
        Stream st = s.streams.openStream(true);
        assertEquals(64 << 10, s.send.write(st, ByteBuffer.allocate(64 << 10), false));
        var batch = new Batch();
        assertTrue(s.pollTransmit(b.id, 0, batch, 8192, s.now()));
        s.writeDone(batch, null, s.now());
        assertTrue(st.snd.sent() > 0 && s.tx.dataPendingOn(b, b.out().lane(0)));

        // A has a small sample in flight past its initial bubble.
        var send = a.out().snd;
        Poke.set(send, "cum", 100L);
        Poke.set(send, "so", 120L);
        var rate = send.re();
        long epoch = rate.blockEpoch();
        assertFalse(rate.bubbleInFlight(send.cum()));
        assertFalse(s.pollTransmit(a.id, 0, batch, 8192, s.now()));
        assertEquals(0, rate.sample(SLOW, false, epoch, false, s.now()));
        assertTrue(rate.bubbleInFlight(send.so()));

        // Pacing B must neither hide its backlog nor release its gate.
        Poke.set(b.out().pace, "gated", true);
        long before = b.out().snd.re().blockEpoch();
        assertFalse(s.pollTransmit(b.id, 0, batch, 8192, s.now()));
        assertEquals(before + 1, b.out().snd.re().blockEpoch());
        assertFalse(s.mp().metrics.open(b));
    }

    @Test void aPipeThatSlowsDownLosesItsOldRateWhenTheWindowPasses() {
        var e = new RateEstimator();
        proven(e, FAST, S);
        proven(e, SLOW, 2 * S);
        assertEquals(FAST, e.value(), "the fast sample is in the window");
        proven(e, SLOW, 10 * S);
        assertEquals(FAST, e.value(), "10 s after the fast sample it is still in");
        proven(e, SLOW, 12 * S);
        assertEquals(SLOW, e.value(), "only the slow samples are left");
    }

    @Test void theRoundCountAgesTheMaximumToo() {
        var e = new RateEstimator();
        proven(e, FAST, S);
        for (long cum = 1; cum <= 11; cum++) assertTrue(e.advance(cum, cum));
        proven(e, SLOW, 2 * S);
        assertEquals(SLOW, e.value(), "ten rounds later the fast sample is out");
    }

    @Test void withoutAnyAcceptedSampleTheLastValueIsKept() {
        var e = new RateEstimator();
        proven(e, FAST, S);
        // Application-limited samples below R_p do not enter, however long the window has passed.
        assertEquals(0, e.sample(SLOW, true, e.blockEpoch(), false, 60 * S));
        assertEquals(FAST, e.value());
    }

    @Test void anApplicationLimitedSampleEntersOnlyAboveTheCurrentRate() {
        var e = new RateEstimator();
        proven(e, SLOW, S);
        assertEquals(0, e.sample(FAST, true, e.blockEpoch(), false, 2 * S));
        assertEquals(FAST, e.value(), "raised, not reported as a bottleneck sample");
    }

    /**
     * In the shared delivery-rate window vector, R_p is the largest
     * bottleneck sample of the last 10 round trips, a round's largest sample leaving 10 s after it was taken; a round
     * keeps only its largest sample, so at most 11 entries are kept and no other cap shortens the window.
     */
    @Test void theWindowKeepsEachRoundsLargestSample() {
        var e = new RateEstimator();
        long[][] steps = {{0, 0, 100, 100}, {0, 10, 150, 150}, {1, 100, 80, 150}, {11, 1100, 50, 80},
                {12, 1200, 60, 60}, {12, 1250, 55, 60}, {12, 11300, 10, 10}, {13, 11400, 20, 20}};
        for (int i = 0; i < steps.length; i++) {
            long[] c = steps[i];
            Poke.set(e, "round", c[0]);
            proven(e, c[2] * 1e6, c[1] * Time.MILLISECOND);
            assertEquals(c[3] * 1e6, e.value(), "step " + i);
            assertTrue((int) Poke.get(e, "sn") <= RateEstimator.ROUNDS + 1, "step " + i + ": entries");
        }
    }
}
