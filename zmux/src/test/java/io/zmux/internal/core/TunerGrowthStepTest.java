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
        t.sent(10 << 20, 100 * ms, true);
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
}
