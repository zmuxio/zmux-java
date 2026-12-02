package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

/** The windowed maximum of R_p, with explicit times and rounds. */
class RateEstimatorTest {
    private static final double FAST = 5e6, SLOW = 3e4;
    private static final long S = Time.SECOND;

    /** A bottleneck (queue-proven) sample. */
    private static double proven(RateEstimator e, double rate, long now) {
        return e.sample(rate, false, e.blockEpoch(), true, now);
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
