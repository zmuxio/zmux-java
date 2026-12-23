package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Public validation of per-pipe probe settings. */
class ProbeTest {
    /** Two ends that agree on a long idle timeout leave an idle multipath session alone for half of it. */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"480,480,240", "480,30,15"})
    void anIdleSessionIsQuietForHalfTheAgreedTimeout(long client, long server, long quiet) throws Exception {
        var clock = new ManualClock();
        try (var loops = EventLoops.create(2)) {
            var fixture = new SessionTestSupport.Fixture(idle(loops, clock, client), idle(loops, clock, server),
                    io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM));
            try {
                for (var session : java.util.List.of(fixture.client, fixture.server)) {
                    assertEquals(Duration.ofSeconds(Math.min(client, server)), session.info().idleTimeout().orElseThrow());
                }
                assertEquals(java.util.Optional.empty(), fixture.client.tuning().liveness().probeInterval());
                var ack = Duration.ofNanos(ManualClock.ACK_DELAY_NANOS);
                for (int i = 0; i < 40; i++) step(fixture, clock, ack);
                long before = pings(fixture);
                long at = 0;
                for (; pings(fixture) == before; at++) step(fixture, clock, Duration.ofSeconds(1));
                assertTrue(at >= quiet - 1 && at < quiet * 3 / 2, "first probe after " + at + " s");
            } finally {
                fixture.close(clock);
            }
        }
    }

    private static ZmuxConfig idle(EventLoops loops, ManualClock clock, long seconds) {
        return SessionTestSupport.configBuilder(loops, 2)
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                .timeouts(Timeouts.builder().maxIdleTimeout(Duration.ofSeconds(seconds)).build())
                .scheduling(Scheduling.builder().noProbation().liveness(Liveness.builder().noKeepAlivePeriod().probeJitter(0).build()).build())
                .build();
    }

    /** Advances and lets both owners answer each other, three turns each. */
    private static void step(SessionTestSupport.Fixture fixture, ManualClock clock, Duration time) throws java.io.IOException {
        clock.advance(time);
        for (int i = 0; i < 3; i++) SessionTestSupport.awaitOwners(fixture.client, fixture.server);
    }

    private static long pings(SessionTestSupport.Fixture fixture) throws java.io.IOException {
        long sent = 0;
        for (var session : java.util.List.of(fixture.client, fixture.server)) {
            for (var pipe : session.pipes()) sent += pipe.stats().orElseThrow().pingsSent();
        }
        return sent;
    }

    @Test void probeSettingsAreValidated() {
        var b = PipeLiveness.builder();
        assertThrows(IllegalArgumentException.class, () -> b.probeInterval(Duration.ofMillis(999)));
        b.probeInterval(Duration.ofSeconds(1));
        assertThrows(IllegalArgumentException.class, () -> b.probeJitter(-0.01));
        assertThrows(IllegalArgumentException.class, () -> b.probeJitter(1));
        assertThrows(IllegalArgumentException.class, () -> b.probeJitter(Double.NaN));
        b.probeJitter(0).probeJitter(0.99);
        assertThrows(IllegalArgumentException.class, () -> Liveness.builder().probeJitter(1));
        assertThrows(IllegalArgumentException.class, () -> Liveness.builder().probeJitter(-1));
        assertEquals(0.5, Liveness.builder().probeJitter(0.5).build().probeJitter());
    }

}
