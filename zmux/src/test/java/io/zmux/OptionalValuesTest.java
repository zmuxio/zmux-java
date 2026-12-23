package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.shaping.ShapingLimits;
import java.time.Duration;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

/** Unset is the default, a set value is taken as it is (zero included), an invalid one is rejected. */
@org.junit.jupiter.api.Timeout(60)
class OptionalValuesTest {
    @Test void configuredBudgetsKeepTheirIdentityAcrossBuilds() {
        var session = ZmuxConfig.builder();
        var listener = ListenerConfig.builder();
        assertNull(session.build().memoryBudget());
        assertNull(listener.build().memoryBudget());
        var budget = MemoryBudget.create(4096);
        var config = session.memoryBudget(budget).build();
        var options = listener.memoryBudget(budget).build();
        assertSame(budget, config.memoryBudget());
        assertSame(budget, options.toBuilder().build().memoryBudget());
        assertThrows(NullPointerException.class, () -> session.memoryBudget(null));
        assertThrows(NullPointerException.class, () -> listener.memoryBudget(null));
    }

    @Test void poolDecisionItemsAreUnsetOrSet() {
        var keep = PoolDecision.KEEP;
        assertEquals(OptionalInt.empty(), keep.count());
        assertEquals(java.util.Optional.empty(), keep.dialAfter());
        assertEquals(java.util.Optional.empty(), keep.recheck());
        assertTrue(keep.liveness().isInherit());
        var l = PipeLiveness.builder();
        assertThrows(IllegalArgumentException.class, () -> l.probeInterval(Duration.ZERO), "0 is not off");
        assertTrue(PipeLiveness.builder().noProbeInterval().build().isNoProbeInterval());
        assertFalse(PipeLiveness.builder().noProbeInterval().probeInterval(Duration.ofSeconds(1)).build().isNoProbeInterval());
        assertEquals(java.util.Optional.of(Duration.ZERO), keep.withDialAfter(Duration.ZERO).dialAfter(), "0: dial at once");
        assertEquals(OptionalDouble.of(0), PipeLiveness.builder().probeJitter(0).build().probeJitter());
        assertThrows(IllegalArgumentException.class, () -> l.probeInterval(Duration.ofMillis(500)));
        assertThrows(IllegalArgumentException.class, () -> l.probeInterval(Duration.ofSeconds(-1)));
        assertThrows(IllegalArgumentException.class, () -> keep.withDialAfter(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> keep.withCount(0));
        assertThrows(IllegalArgumentException.class, () -> l.probeJitter(1));
    }

    @Test void pipeOptionsTurnIdleProbesOffExplicitly() {
        var off = PipeOptions.builder().liveness(PipeLiveness.builder().noProbeInterval().build()).build();
        assertEquals(0, off.join().probeInterval());
        assertEquals(-1, PipeOptions.defaults().join().probeInterval(), "unset: the session's");
        var inherit = PipeLiveness.inherit();
        assertEquals(0, off.withLiveness(inherit).join().probeInterval());
        assertEquals(-1, PipeOptions.defaults().withLiveness(inherit).join().probeInterval());
        assertEquals(0, PipeOptions.defaults().withLiveness(PipeLiveness.builder().noProbeInterval().build()).join().probeInterval());
        assertEquals(1_000_000_000, off.withLiveness(PipeLiveness.builder().probeInterval(Duration.ofSeconds(1)).build()).join().probeInterval());
        assertThrows(IllegalArgumentException.class, () -> PipeLiveness.builder().probeInterval(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> PipeLiveness.builder().probeInterval(Duration.ofMillis(999)));
    }

    @Test void offSettingsAreNotValues() {
        var d = ZmuxConfig.defaults();
        assertEquals(Optional.of(ZmuxConfig.DEFAULT_HANDSHAKE_TIMEOUT), d.timeouts().handshakeTimeout());
        assertEquals(Optional.empty(), ZmuxConfig.builder().timeouts(Timeouts.builder().noHandshakeTimeout().build()).build().timeouts().handshakeTimeout());
        assertEquals(Optional.empty(), ZmuxConfig.builder().timeouts(Timeouts.builder().noMaxIdleTimeout().build()).build().timeouts().maxIdleTimeout());
        assertEquals(Optional.empty(), ZmuxConfig.builder()
                .scheduling(Scheduling.builder().liveness(Liveness.builder().noKeepAlivePeriod().build()).build()).build().scheduling().liveness().keepAlivePeriod());
        var t = ZmuxConfig.builder();
        var lt = Liveness.builder();
        assertThrows(IllegalArgumentException.class, () -> lt.keepAlivePeriod(Duration.ZERO), "0 has no meaning");
        assertThrows(IllegalArgumentException.class, () -> lt.keepAlivePeriod(Duration.ofMillis(999)));
        assertEquals(Optional.of(Duration.ofSeconds(1)), Liveness.builder().keepAlivePeriod(Duration.ofSeconds(1)).build().keepAlivePeriod());
        assertEquals(Optional.of(Duration.ZERO), ZmuxConfig.builder()
                .timeouts(Timeouts.builder().handshakeTimeout(Duration.ZERO).build()).build().timeouts().handshakeTimeout());
        assertThrows(IllegalArgumentException.class, () -> t.timeouts(Timeouts.builder().maxIdleTimeout(Duration.ZERO).build()), "below the 1 ms unit");
        assertThrows(IllegalArgumentException.class, () -> t.timeouts(Timeouts.builder().maxIdleTimeout(Duration.ofNanos(999_999)).build()));
        assertThrows(IllegalArgumentException.class, () -> lt.keepAlivePeriod(Duration.ofNanos(-1)));
        var cfg = ZmuxConfig.builder()
                .timeouts(Timeouts.builder().noHandshakeTimeout().noMaxIdleTimeout().build())
                .scheduling(Scheduling.builder().liveness(Liveness.builder().noKeepAlivePeriod().build()).build())
                .memoryBudget(MemoryBudget.unlimited()).build();
        assertEquals(Long.MAX_VALUE, cfg.memoryBudget().limit());
        var core = cfg.toCore(io.zmux.internal.core.CoreConfig.Role.INITIATOR, io.zmux.internal.core.CoreConfig.Role.INITIATOR);
        assertEquals(io.zmux.internal.core.Time.NEVER, core.handshakeTimeout());
        assertEquals(0, core.local().maxIdleTimeoutMillis, "none announced");
        assertEquals(io.zmux.internal.core.CoreConfig.OFF, core.keepAlive());
        assertEquals(io.zmux.internal.core.CoreConfig.UNLIMITED, core.budget().limit());
        var zero = ZmuxConfig.builder()
                .memoryBudget(MemoryBudget.create(0)).build()
                .toCore(io.zmux.internal.core.CoreConfig.Role.INITIATOR, io.zmux.internal.core.CoreConfig.Role.INITIATOR);
        assertEquals(0, zero.budget().limit());
        assertEquals(Long.MAX_VALUE, ListenerConfig.builder().memoryBudget(MemoryBudget.unlimited()).build().memoryBudget().limit());
        assertThrows(IllegalArgumentException.class, () -> MemoryBudget.create(-1));
    }

    @Test void pipeOptionsRejectZeroLivenessBounds() {
        assertThrows(IllegalArgumentException.class, () -> PipeLiveness.builder().suspectFloor(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> PipeLiveness.builder().deadTimeout(Duration.ZERO));
        assertEquals(0, PipeOptions.defaults().join().suspectFloor(), "unset: the session's");
        assertEquals(50_000_000, PipeOptions.builder().liveness(PipeLiveness.builder().suspectFloor(Duration.ofMillis(50)).build()).build().join().suspectFloor());
    }

    @Test void multipathLivenessBoundsAreUnsetUntilSet() {
        var m = ZmuxConfig.defaults();
        assertEquals(Liveness.DEFAULT_SUSPECT_FLOOR, m.scheduling().liveness().suspectFloor());
        assertEquals(Optional.empty(), m.scheduling().liveness().deadTimeout());
        assertEquals(Optional.empty(), m.scheduling().probation());
        assertThrows(IllegalArgumentException.class, () -> Liveness.builder().suspectFloor(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> Liveness.builder().deadTimeout(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().scheduling(Scheduling.builder().probation(Duration.ZERO).build()), "0 is not off");
        assertEquals(Optional.of(Duration.ZERO), ZmuxConfig.builder().scheduling(Scheduling.builder().noProbation().build()).build().scheduling().probation());
    }

    @Test void standbyProbeIsOneSecondUnlessSet() {
        var m = Liveness.builder();
        assertEquals(Optional.of(Duration.ofSeconds(1)), Liveness.defaults().standbyProbe());
        assertEquals(Optional.empty(), Liveness.builder().noStandbyProbe().build().standbyProbe(), "off");
        assertEquals(Optional.empty(), Liveness.builder().noProbeInterval().build().probeInterval(), "off");
        assertTrue(Liveness.builder().noProbeInterval().build().isNoProbeInterval());
        assertFalse(Liveness.builder().noProbeInterval().probeInterval(Duration.ofSeconds(2)).build().isNoProbeInterval());
        assertEquals(Optional.empty(), Liveness.defaults().probeInterval(), "after the idle timeout");
        assertFalse(Liveness.defaults().isNoProbeInterval());
        assertNotEquals(Liveness.defaults(), Liveness.builder().noProbeInterval().build());
        for (var settings : java.util.List.of(Liveness.defaults(), Liveness.builder().noProbeInterval().build(),
                Liveness.builder().probeInterval(Duration.ofSeconds(2)).build())) {
            assertEquals(settings, settings.toBuilder().build());
        }
        assertThrows(IllegalArgumentException.class, () -> m.standbyProbe(Duration.ZERO), "0 is not off");
        assertThrows(IllegalArgumentException.class, () -> m.probeInterval(Duration.ZERO), "0 is not off");
        assertThrows(IllegalArgumentException.class, () -> m.standbyProbe(Duration.ofMillis(500)));
        assertThrows(IllegalArgumentException.class, () -> m.standbyProbe(Duration.ofSeconds(-1)));
    }

    @Test void qualityBandHalvesAreOffUnlessSetAndValuesAreCheckedWhereSet() {
        var rate = QualityBand.builder().rateRatio(1.5).build();
        assertEquals(java.util.Optional.of(QualityBand.DEFAULT_MIN_INTERVAL), rate.minInterval());
        assertEquals(java.util.Optional.empty(), rate.rtt(), "not called: off");
        assertEquals(1.5, rate.rateRatio().orElseThrow());
        var rtt = QualityBand.builder().rtt(Duration.ofMillis(5)).noMinInterval().build();
        assertEquals(java.util.OptionalDouble.empty(), rtt.rateRatio(), "not called: off");
        assertEquals(java.util.Optional.empty(), rtt.minInterval(), "no minimum");
        assertEquals(1.0, QualityBand.builder().rateRatio(1.0).build().rateRatio().orElseThrow(), "1 is valid");
        assertThrows(IllegalArgumentException.class, () -> QualityBand.builder().build(), "both halves off");
        assertThrows(IllegalArgumentException.class, () -> QualityBand.builder().noMinInterval().build(), "both halves off");
        assertThrows(IllegalArgumentException.class, () -> QualityBand.builder().rtt(Duration.ZERO), "0 is not off");
        assertThrows(IllegalArgumentException.class, () -> QualityBand.builder().rtt(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> QualityBand.builder().minInterval(Duration.ZERO), "0 is not no minimum");
        assertThrows(IllegalArgumentException.class, () -> QualityBand.builder().minInterval(Duration.ofNanos(-1)));
        for (double bad : new double[] {0, 0.5, -1, Double.NaN, Double.POSITIVE_INFINITY})
            assertThrows(IllegalArgumentException.class, () -> QualityBand.builder().rateRatio(bad), String.valueOf(bad));
    }

    @Test void oneWaitIsBoundedByDefault() {
        var d = ShapingLimits.defaults();
        assertTrue(d.accounts().isEmpty());
        assertNull(d.maxAddedDelay());
        assertEquals(Duration.ofMillis(2), d.maxAddedDelay(io.zmux.shaping.ShapingBudget.LIGHTWEIGHT));
    }

    @Test void recheckIsPositiveAndItsEffectFlooredByMinRecheck() {
        assertEquals(0, PoolDecision.KEEP.recheckNanos(), "unset: no extra look");
        assertEquals(PoolDecision.MIN_RECHECK.toNanos(), PoolDecision.KEEP.withRecheck(Duration.ofNanos(1)).recheckNanos());
        assertEquals(Duration.ofHours(1), PoolDecision.KEEP.withRecheck(Duration.ofHours(1)).recheck().orElseThrow(), "no upper bound");
        assertThrows(IllegalArgumentException.class, () -> PoolDecision.KEEP.withRecheck(Duration.ZERO), "0 is not a recheck");
        assertThrows(IllegalArgumentException.class, () -> PoolDecision.KEEP.withRecheck(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> PoolDecision.KEEP.withDialAfter(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> PoolDecision.KEEP.withCount(0));
    }

}
