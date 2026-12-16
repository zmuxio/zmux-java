package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * A blocked credit loop that waited 30 s on a stalled sender is not a round trip of the path: the window it targets
 * is far beyond the path's BDP, and a window moves only one doubling towards it per update (a relay whose downstream
 * stalled grew a session window from 8 MB to nearly its whole 1 GiB budget in one step).
 */
class TunerGrowthStepTest {
    @Test void aStalledLoopGrowsAWindowOneStep() {
        long ms = Time.MILLISECOND;
        Tuner t = new Tuner();
        t.arrived(0, 0, null, x -> 10 * ms);
        t.arrived(10 << 20, 100 * ms, null, x -> 10 * ms);
        t.sent(10 << 20, 10 << 20, 0, 100 * ms);
        t.arrived((10 << 20) + 1, 100 * ms + 30 * Time.SECOND, null, x -> 10 * ms);
        long rtt = Math.max(10 * ms, t.minLoopSeen());
        assertTrue(rtt >= 30 * Time.SECOND, "the stalled loop was not sampled: " + rtt);
        long window = 8 << 20;
        long target = (long) (t.maxRate() * Tuner.K * rtt / 1e9);
        assertTrue(target > 100L * window, "the stall's target " + target);
        assertEquals(2 * window, WindowTuner.growthStep(target, window));
        assertEquals(window + 1, WindowTuner.growthStep(window + 1, window));
        assertEquals(Long.MAX_VALUE, WindowTuner.growthStep(Long.MAX_VALUE, Long.MAX_VALUE - 1));
    }

    @Test void repeatedExhaustionTrialsWaitForServiceGainAndFreshEvidence() {
        long ms = Time.MILLISECOND;
        Tuner t = new Tuner();
        Tuner.Span interval = ignored -> ms;
        t.data(0, 500, 500, 1, 0, 1000, null, interval);
        t.data(500, 1000, 500, 1, 2 * ms, 1000, null, interval);
        t.sent(1000, 1000, 0, 19 * ms);
        t.data(1000, 1400, 400, 1, 20 * ms, 1000, null, interval);
        assertEquals(1000, t.proposal(1000, 1));
        t.sent(1400, 1400, 0, 29 * ms);
        t.data(1400, 1800, 400, 1, 30 * ms, 1000, null, interval);
        assertEquals(1250, t.proposal(1000, 1));
        t.grew(1250, 2100, true, 30 * ms);
        t.data(1800, 2100, 300, 1, 31 * ms, 1250, null, interval);
        t.sent(2100, 2100, 0, 31 * ms);
        t.data(2100, 2725, 625, 1, 80 * ms, 1250, null, interval);
        assertEquals(1250, t.proposal(1250, 1), "incomplete post-trial measurement");
        t.data(2725, 3350, 625, 1, 83 * ms, 1250, null, interval);
        t.sent(3350, 3350, 0, 83 * ms);
        t.data(3350, 3975, 625, 1, 150 * ms, 1250, null, interval);
        assertEquals(1250, t.proposal(1250, 1), "plateau");
        t.data(3975, 4600, 625, 1, 151 * ms, 1250, null, interval);
        assertEquals(1250, t.proposal(1250, 1), "the 1 ms burst followed a 67 ms wait");
        t.sent(4600, 4600, 0, 151 * ms);
        t.data(4600, 4601, 1, 1, 170 * ms, 1250, null, interval);
        assertEquals(1250, t.proposal(1250, 1), "fresh blockage alone cannot end a plateau");
        t.data(4601, 5850, 1249, 1, 171 * ms, 1250, null, interval);
        t.data(5850, 7100, 1250, 1, 173 * ms, 1250, null, interval);
        assertEquals(1250, t.proposal(1250, 1), "improvement alone cannot authorize a trial");
        t.sent(7100, 7100, 0, 173 * ms);
        t.data(7100, 7101, 1, 1, 190 * ms, 1250, null, interval);
        assertTrue(t.proposal(1250, 1) > 1250);
    }
}
