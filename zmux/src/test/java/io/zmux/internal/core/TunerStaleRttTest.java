package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * A window whose base RTT is a minimum from before the path grew longer (0.6 ms; the path now
 * takes 400 ms at 25 MB/s): blocked at each limit, the sender delivers one window per round trip,
 * and the blocked credit-loop samples raise the RTT the window targets, so it reaches the path's
 * BDP instead of holding the rate at one window per round trip.
 */
class TunerStaleRttTest {
    @Test
    void aSameTickObservationExpiresWithItsRateInterval() {
        Tuner tuner = new Tuner();
        Tuner.Span span = t -> 10 * Time.MILLISECOND;
        long now = 2 * Time.MILLISECOND;
        assertEquals(-1, tuner.minLoopSeen());
        tuner.sent(10, 0, true);
        tuner.arrived(11, now, null, span);
        assertEquals(now, tuner.minLoopSeen());
        tuner.sent(20, now, true);
        tuner.arrived(21, now, null, span);
        assertEquals(0, tuner.minLoopSeen());

        for (int i = 1; i <= 4; i++) {
            now += 10 * Time.MILLISECOND;
            tuner.arrived(21 + i, now, null, span);
            assertEquals(i == 4 ? -1 : 0, tuner.minLoopSeen());
        }
        tuner.sent(30, now, true);
        tuner.arrived(31, now + 2 * Time.MILLISECOND, null, span);
        assertEquals(2 * Time.MILLISECOND, tuner.minLoopSeen());
    }

    @Test
    void aBackwardClockReadingConsumesThePendingSampleWithoutUpdatingEitherFilter() {
        Tuner tuner = new Tuner();
        Tuner.MinFilter loopMin = new Tuner.MinFilter();
        Tuner.Span span = t -> Time.MILLISECOND;
        tuner.sent(1, 1000, true);
        tuner.arrived(2, 900, loopMin, span);
        tuner.arrived(3, 1200, loopMin, span);
        assertEquals(-1, tuner.minLoopSeen());
        assertFalse(loopMin.has());

        tuner.sent(3, 1200, true);
        tuner.arrived(4, 1700, loopMin, span);
        tuner.sent(4, 2500, true);
        tuner.arrived(5, 2000, loopMin, span);
        assertEquals(500, tuner.minLoopSeen());
        assertEquals(500, loopMin.value());
    }

    @Test
    void staleMinimumRttGivesWayToTheBlockedLoop() {
        long rtt = 400 * Time.MILLISECOND;
        long stale = 600 * Time.MICROSECOND;
        long bdp = 10_000_000; // 25 MB/s x 400 ms
        Tuner t = new Tuner();
        long now = 0;
        long window = 1 << 20;
        long off = 0;
        for (int i = 0; i < 20; i++) {
            t.sent(off, now, window <= bdp);
            arrived(t, off, now, stale);
            now += rtt;
            off += Math.min(window, bdp);
            arrived(t, off, now, stale);
            long scopeRtt = Math.max(stale, t.minLoopSeen());
            window = Math.max(window, (long) (t.maxRate() * Tuner.K * scopeRtt / 1e9));
        }
        assertTrue(window >= bdp, "window " + window + " below the path BDP " + bdp);
    }

    /** As WindowTuner: the scope RTT is the base raised to the blocked credit-loop samples. */
    private static void arrived(Tuner t, long off, long now, long base) {
        t.arrived(off, now, null, x -> Math.max(Tuner.RATE_FLOOR, Math.max(base, x.minLoopSeen())));
    }

    /**
     * A blocked credit-loop sample that lengthens the scope RTT (1 s against a 200 ms base) applies to the interval
     * the same arrival closes: taken before it, the 200 ms interval ends there and a rate sample of the stalled
     * second (window-limited, far below the path rate) replaces a full-interval one, holding the window down.
     */
    @Test
    void aLoopSampleLengthensTheIntervalItArrivesIn() {
        long base = 200 * Time.MILLISECOND;
        Tuner t = new Tuner();
        arrived(t, 1000, 0, base);
        t.sent(1_000_000, 0, true);
        arrived(t, 1_000_000, 300 * Time.MILLISECOND, base); // reaches the old limit: blocked
        int n = t.intervals();
        arrived(t, 1_000_001, Time.SECOND, base); // first byte beyond it: a 1 s loop sample
        assertEquals(Time.SECOND, t.minLoopSeen());
        assertEquals(n, t.intervals(), "the interval ended on the RTT before the loop sample");
    }
}
