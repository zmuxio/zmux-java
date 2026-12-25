package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;

/** The pace a pipe shows through the gaps between its acknowledgements, and the time bytes may take by it. */
class ServicePaceTest {
    private static final long MS = Time.MILLISECOND;

    /** n bytes that kept the pipe busy for between least and most. */
    private record Gap(long n, long least, long most) {}

    /** A gap whose bytes were all there from its start took what it took. */
    private static Gap gap(long n, long ms) { return new Gap(n, ms * MS, ms * MS); }

    private record Case(String name, long bytes, long time, Gap... gaps) {}

    private static ServicePace pace(long bytes, long time) {
        var pace = new ServicePace();
        pace.observe(bytes, time, time, 0);
        return pace;
    }

    private static void assertPace(long bytes, long time, ServicePace pace, String name) {
        assertEquals(bytes, Poke.get(pace, "bytes"), name + ": bytes");
        assertEquals(time, Poke.get(pace, "time"), name + ": time");
    }

    @Test void onlyRepeatedSlownessAndSureSpeedChangeThePace() {
        var first = gap(16000, 250);
        for (var c : List.of(
                new Case("packet", 0, 0, gap(ServicePace.PACKET, 100)),
                new Case("first", 16000, 250, first),
                new Case("larger", 32000, 10, first, gap(32000, 10)),
                new Case("within jitter", 16000, 250, first, gap(8000, 134), gap(8000, 134)),
                new Case("one slow", 16000, 250, first, gap(8000, 136)),
                new Case("two slow", 8000, 136, first, gap(8000, 900), gap(8000, 136)),
                new Case("two slow, not in a row", 16000, 250, first, gap(8000, 900), gap(8000, 125), gap(8000, 136)),
                new Case("two slow with a packet between", 8000, 136, first, gap(8000, 900), gap(100, 1), gap(8000, 136)),
                new Case("slow perhaps", 16000, 250, first, new Gap(8000, 0, 900 * MS), new Gap(8000, 0, 900 * MS)),
                new Case("as many bytes faster", 16000, 1, first, gap(16000, 1)),
                new Case("faster perhaps", 16000, 250, first, new Gap(16000, MS, 250 * MS)),
                new Case("fewer bytes faster", 16000, 250, first, gap(8000, 1)),
                new Case("as many over two gaps", 16000, 2, first, gap(8000, 1), gap(8000, 1)),
                new Case("as many over two gaps, no faster", 16000, 250, first, gap(8000, 126), gap(8000, 126)))) {
            var pace = new ServicePace();
            for (var g : c.gaps) pace.observe(g.n, g.least, g.most, 10 * MS);
            assertPace(c.bytes, c.time * MS, pace, c.name);
        }
    }

    /** The pipe was busy at least since the newest of the batches can have reached it, at most since the oldest. */
    @Test void anAdvanceOverBatchesOfDifferentTimesCountsNoIdleTime() {
        var rtt = new RttEstimator();
        rtt.update(10 * MS, 0, 0, 0, false);
        var pace = new ServicePace();
        pace.advanced(0, 16000, sample(8000, 0), sample(16000, 500 * MS), 0, rtt, 25 * MS, 600 * MS);
        assertPace(16000, 90 * MS, pace, "after an idle time");
        // The peer held the next acknowledgement back; the bytes of the first batch count from its start only.
        pace = new ServicePace();
        pace.advanced(0, 20000, sample(20000, 0), sample(20000, 0), 20 * MS, rtt, 25 * MS, 130 * MS);
        assertPace(8000, 100 * MS, pace, "held back");
    }

    private static Pipe.Sample sample(long end, long sent) {
        return new Pipe.Sample(end, sent, 0, sent, sent, 0, false, 0, false, 8000, 0, 0, 0, 0, true, 0, 0, false);
    }

    @Test void muchMoreThanShownMayTakeAsLongAsUnproven() {
        var pace = pace(16000, 250 * MS);
        long unproven = 900 * MS;
        long[][] cases = {{0, 0, 0}, {8000, 125 * MS, 125 * MS}, {32000, 500 * MS, 500 * MS},
                {32001, 500 * MS + 15625, unproven}, {80000, 1250 * MS, 1250 * MS}};
        for (long[] c : cases) {
            assertEquals(c[1], pace.proven(c[0]), c[0] + " bytes proven");
            assertEquals(c[2], pace.transmit(c[0], unproven), c[0] + " bytes");
        }
        var none = new ServicePace();
        assertEquals(0, none.transmit(ServicePace.PACKET, unproven));
        assertEquals(unproven, none.transmit(ServicePace.PACKET + 1, unproven));
    }
}
