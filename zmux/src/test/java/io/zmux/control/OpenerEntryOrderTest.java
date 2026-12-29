package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ChangeRequest;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.ManualClock;
import io.zmux.PipeOptions;
import io.zmux.RuntimeConfig;
import io.zmux.SessionTestSupport;
import io.zmux.ZmuxSession;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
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
    private interface Block { void apply(ZmuxSession session, long[] degradedUntil, ManualClock clock) throws Exception; }

    private record Outcome(Attempt.Disposition disposition, Map<SessionControl.Blocking, Long> counted) {}

    private static Outcome start(Block block) throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        try (var loops = EventLoops.create(2)) {
            var fixture = new SessionTestSupport.Fixture(
                    SessionTestSupport.configBuilder(loops, 4).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()).build());
            CarrierOpener opener = request -> { throw new AssertionError("a refused start opens nothing"); };
            var candidate = Candidate.builder("later", CarrierKind.STREAMING, opener).canStart(false).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder("opener-entry-order", List.of(candidate)).clockDomain(domain).build();
            var controller = new SessionController(options);
            try (controller) {
                var session = fixture.client;
                var snapshot = session.membership().capacity();
                var request = ChangeRequest.builder(snapshot.policyRevision(), snapshot.observed(), TIMEOUT).add(List.of(candidate.member())).build();
                long[] degradedUntil = {0};
                var host = new CarrierCache.HostGates() {
                    @Override public long dialAfter() { return 0; }
                    @Override public long degradedUntil() { return degradedUntil[0]; }
                };
                var admitted = Transaction.begin(session, request, controller.new Owner(), candidate, false, host, null, null);
                try (var change = admitted.change()) {
                    var held = new CountDownLatch(1);
                    var refused = new CountDownLatch(1);
                    SessionTestSupport.refused(session, refused::countDown);
                    SessionTestSupport.hold(session, held);
                    Attempt attempt;
                    try {
                        attempt = change.startControllerMember(0, opener, null, Attempt.Cause.GROWTH);
                        block.apply(session, degradedUntil, clock);
                    } finally {
                        held.countDown();
                    }
                    var result = attempt.completion().get(20, TimeUnit.SECONDS);
                    // A verdict can publish completion before the worker records its refusal.
                    assertTrue(refused.await(5, TimeUnit.SECONDS));
                    return new Outcome(result.disposition(),
                            controller.cache.retryMetrics(candidate.cacheKey(), CarrierKind.STREAMING, "").suppressions());
                }
            } finally {
                fixture.client.abort(0, "test complete");
                fixture.server.abort(0, "test complete");
                fixture.close(clock);
                // The next case reuses the domain name.
                controller.done().get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static void degrade(long[] until, ManualClock clock) {
        until[0] = clock.now() + Duration.ofHours(1).toNanos();
    }

    private static void refuseJoins(ZmuxSession session) throws Exception {
        io.zmux.control.Ports.ACCESS.run(session, op -> { CoreProbe.refuseJoinForResources(io.zmux.control.Ports.ACCESS.driver(session).core()); return null; });
    }

    @Test void aDegradedStartPastItsDeadlineReportsCooling() throws Exception {
        var outcome = start((session, until, clock) -> {
            degrade(until, clock);
            // Cross the deadline inside opener entry, so its verdict cannot run first.
            Ports.ACCESS.binding(session).beforeEntryDeadline = () -> clock.jump(TIMEOUT.plusSeconds(1));
        });
        assertEquals(Map.of(SessionControl.Blocking.COOLING, 1L), outcome.counted());
        assertEquals(Attempt.Disposition.NO_LONGER_NEEDED, outcome.disposition());
    }

    @Test void aDeadlineVerdictBeforeEntryExpiresEvenADegradedStart() throws Exception {
        var outcome = start((session, until, clock) -> {
            degrade(until, clock);
            // Removing an earlier wake re-arms the now overdue deadline, even after a jump.
            Runnable cancel = (Runnable) Ports.ACCESS.run(session, op ->
                    Ports.ACCESS.driver(session).capacityDeadline(clock.now() + 1, () -> {}));
            clock.jump(TIMEOUT.plusSeconds(1));
            cancel.run();
            SessionTestSupport.afterRound(session);
        });
        assertEquals(Map.of(SessionControl.Blocking.DEADLINE, 1L), outcome.counted());
        assertEquals(Attempt.Disposition.DEADLINE, outcome.disposition());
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
            session.membership().setSessionPolicy(session.membership().sessionPolicy().withRevision(session.membership().sessionPolicy().revision() + 1));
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
            session.membership().setSessionPolicy(session.membership().sessionPolicy().withRevision(session.membership().sessionPolicy().revision() + 1)
                    .withTopology(Map.of("later", Directions.NONE)));
        });
        assertEquals(Map.of(SessionControl.Blocking.UNAUTHORIZED, 1L), outcome.counted());
    }

    /** The bootstrap opener entry checks the key's gates before the deadline too. */
    @Test void aCoolingBootstrapStartPastItsDeadlineReportsCooling() throws Exception {
        CarrierOpener opener = request -> { throw new AssertionError("a refused start opens nothing"); };
        var candidate = Candidate.builder("boot", CarrierKind.STREAMING, opener).canStart(false).layout(List.of(DUPLEX)).build();
        try (var controller = new SessionController(SessionController.Options.builder("bootstrap-entry-order", List.of(candidate)).build())) {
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
