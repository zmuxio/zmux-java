package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import io.zmux.internal.core.CoreProbe;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The opener-entry gates in their fixed order: binding, authorization, topology, the timed gates
 * (recovery_wait, cooling with the degradation, peer_retry, refusal_backoff), dial_after, in_flight, deadline. A start
 * blocked by several reports the first.
 */
@Timeout(60)
class OpenerEntryOrderTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    /** What blocks the held start once its key is reserved. */
    private interface Block { void apply(ZmuxSession session, long[] degradedUntil, SpliceHooksTest.ManualClock clock) throws Exception; }

    private record Outcome(Attempt.Disposition disposition, Map<SessionControl.Blocking, Long> counted) {}

    private static Outcome start(Block block) throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = SessionControllerTest.domain(clock);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).build())) {
            CarrierOpener opener = (setup, request) -> { throw new AssertionError("a refused start opens nothing"); };
            var candidate = new SessionController.Candidate("later", "later", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(DUPLEX), opener);
            var options = SessionController.Options.of("opener-entry-order", List.of(candidate)).withClockDomain(domain);
            try (var controller = new SessionController(options)) {
                var session = fixture.client;
                var snapshot = session.capacity();
                var request = new ChangeRequest(snapshot.policyRevision(), snapshot.observed(), TIMEOUT,
                        List.of(candidate.member()), Set.of(), 0);
                long[] degradedUntil = {0};
                var host = new CarrierCache.HostGates() {
                    @Override public long dialAfter() { return 0; }
                    @Override public long degradedUntil() { return degradedUntil[0]; }
                };
                var admitted = CapacityChange.begin(session, request, controller.new Owner(), candidate, false, host, null, null);
                try (var change = admitted.change()) {
                    var held = new CountDownLatch(1);
                    session.holdNextOpenerStart(held);
                    Attempt attempt;
                    try {
                        attempt = change.startControllerMember(0, opener, null, Attempt.Cause.GROWTH);
                        block.apply(session, degradedUntil, clock);
                    } finally {
                        held.countDown();
                    }
                    var result = attempt.completion().get(20, TimeUnit.SECONDS);
                    return new Outcome(result.disposition(),
                            controller.cache.retryMetrics(candidate.cacheKey(), CarrierKind.STREAMING, "").suppressions());
                }
            }
        }
    }

    private static void degrade(long[] until, SpliceHooksTest.ManualClock clock) {
        until[0] = clock.now() + Duration.ofHours(1).toNanos();
    }

    private static void refuseJoins(ZmuxSession session) throws Exception {
        session.run(op -> { CoreProbe.refuseJoinForResources(session.core); return null; });
    }

    @Test void aDegradedStartPastItsDeadlineReportsCooling() throws Exception {
        var outcome = start((session, until, clock) -> {
            degrade(until, clock);
            // The deadline passed; its verdict has not run yet.
            clock.jump(TIMEOUT.plusSeconds(1));
        });
        assertEquals(Map.of(SessionControl.Blocking.COOLING, 1L), outcome.counted());
        assertEquals(Attempt.Disposition.NO_LONGER_NEEDED, outcome.disposition());
    }

    @Test void coolingComesBeforeTheRefusalBackoff() throws Exception {
        var outcome = start((session, until, clock) -> {
            degrade(until, clock);
            refuseJoins(session);
        });
        assertEquals(Map.of(SessionControl.Blocking.COOLING, 1L), outcome.counted());
    }

    @Test void authorizationComesBeforeTheRefusalBackoff() throws Exception {
        var outcome = start((session, until, clock) -> {
            refuseJoins(session);
            session.setSessionPolicy(session.sessionPolicy().withRevision(session.sessionPolicy().revision() + 1));
        });
        assertEquals(Map.of(SessionControl.Blocking.UNAUTHORIZED, 1L), outcome.counted());
    }

    /**
     * A topology exclusion is applied with a new policy revision, so the start sees both; either is authorization,
     * which comes before the refusal backoff.
     */
    @Test void aTopologyExclusionComesBeforeTheRefusalBackoff() throws Exception {
        var outcome = start((session, until, clock) -> {
            refuseJoins(session);
            session.setSessionPolicy(session.sessionPolicy().withRevision(session.sessionPolicy().revision() + 1)
                    .withTopology(Map.of("later", Directions.NONE)));
        });
        assertEquals(Map.of(SessionControl.Blocking.UNAUTHORIZED, 1L), outcome.counted());
    }

    /** The bootstrap opener entry checks the key's gates before the deadline too. */
    @Test void aCoolingBootstrapStartPastItsDeadlineReportsCooling() throws Exception {
        CarrierOpener opener = (setup, request) -> { throw new AssertionError("a refused start opens nothing"); };
        var candidate = new SessionController.Candidate("boot", "boot", CarrierKind.STREAMING, "", 0, false, false,
                List.of(DUPLEX), opener);
        try (var controller = new SessionController(SessionController.Options.of("bootstrap-entry-order", List.of(candidate)))) {
            var lease = controller.new Owner().acquire(candidate, false, 1, false, () -> 0, io.zmux.internal.core.Time.NEVER).lease();
            assertNotNull(lease);
            try (lease) {
                controller.cache.report(candidate.cacheKey(), CarrierKind.STREAMING, "", CarrierCache.Outcome.FAILED);
                assertThrows(java.io.InterruptedIOException.class, () -> BootstrapRace.enter(lease, candidate.id(), false, true));
            }
            assertEquals(Map.of(SessionControl.Blocking.COOLING, 1L),
                    controller.cache.retryMetrics(candidate.cacheKey(), CarrierKind.STREAMING, "").suppressions());
        }
    }
}
