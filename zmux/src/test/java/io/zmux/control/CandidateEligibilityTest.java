package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CapacityLimits;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Direction;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.ManualClock;
import io.zmux.MemberId;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.SessionTestSupport;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.control.EligibilityUpdate.Qualification;
import io.zmux.control.EligibilityUpdate.State;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Direction degradation: the update rules, ranking within a stage and tier, and the ordinary-start gate. */
@Timeout(60)
class CandidateEligibilityTest {
    private static final CarrierKind KIND = CarrierKind.QUIC;
    private static final long BINDING = 7;
    private static final MemberId MEMBER = new MemberId(1);
    private static final PipeId PIPE = PipeId.of(2);

    private final ManualClock clock = new ManualClock();

    private static Candidate candidate(String id, long tier) {
        CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
        return Candidate.builder(id, KIND, unused).tier(tier).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
    }

    private static CapacitySnapshot capacity(long policy, boolean member) {
        var members = member ? List.of(new CapacitySnapshot.Member(MEMBER, "a", false, List.of(PIPE), Directions.BOTH,
                Directions.BOTH, Directions.BOTH, true, false, 0, false, List.of())) : List.<CapacitySnapshot.Member>of();
        return new CapacitySnapshot(0, policy, 0, 0, Directions.BOTH, Directions.BOTH, Directions.BOTH, members, 64, 0, 0,
                0, 0, 0, 0, CapacityLimits.defaults(), Map.of());
    }

    private class Context implements CandidateEligibility.Context {
        final CapacitySnapshot capacity = CandidateEligibilityTest.capacity(1, true);
        final Map<String, Candidate> candidates = Map.of("a", CandidateEligibilityTest.candidate("a", 0), "b", CandidateEligibilityTest.candidate("b", 0));

        @Override public long binding() { return BINDING; }
        @Override public long now() { return clock.now(); }
        @Override public CapacitySnapshot capacity() { return capacity; }
        @Override public Candidate candidate(String id) { return candidates.get(id); }
        @Override public int candidates() { return candidates.size(); }
        @Override public boolean validQualityInput(SessionTarget.QualityInput input) { return true; }
    }

    private SessionTarget.QualityInput evidence(Direction direction, long validFor) {
        return new SessionTarget.QualityInput(BINDING, 1, MEMBER, PIPE, direction, 1,
                SessionTarget.QualityInput.Field.LOSS, 1, clock.now(), clock.now() + validFor, null, 0);
    }

    private static EligibilityUpdate update(long generation, long sequence, Qualification... q) {
        return new EligibilityUpdate(generation, sequence, List.of(q));
    }

    @Test void updatesFollowGenerationAndSequenceAndTheirRules() {
        var context = new Context();
        var a = context.candidates.get("a");
        long minute = Duration.ofMinutes(1).toNanos();
        var send = evidence(Direction.OUTBOUND, minute);
        var state = CandidateEligibility.NONE.apply(update(1, 1,
                new Qualification("a", Direction.OUTBOUND, State.DEGRADED, send, null)), context);
        assertEquals(clock.now() + minute, state.degradedUntil(a, Directions.SEND, clock.now(), context.capacity));
        assertEquals(0, state.degradedUntil(a, Directions.RECEIVE, clock.now(), context.capacity), "only the needed direction");

        var stale = state;
        assertThrows(SessionController.EligibilityOrderException.class, () -> stale.apply(update(1, 1), context));
        assertThrows(IllegalArgumentException.class, () -> stale.apply(update(1, 2,
                new Qualification("a", Direction.OUTBOUND, State.HEALTHY, send, 5L)), context), "retry only when degraded");
        assertThrows(IllegalArgumentException.class, () -> stale.apply(update(1, 2,
                new Qualification("a", Direction.OUTBOUND, State.UNKNOWN, null, null),
                new Qualification("a", Direction.OUTBOUND, State.UNKNOWN, null, null)), context), "duplicate key");
        assertThrows(SessionController.StaleDecisionException.class, () -> stale.apply(update(1, 2,
                new Qualification("a", Direction.INBOUND, State.DEGRADED, send, null)), context), "evidence of the other direction");

        // A retry time outlives its evidence; an omitted or unknown entry clears only the evidence-based part.
        long retry = clock.now() + 2 * minute;
        state = state.apply(update(1, 2, new Qualification("a", Direction.OUTBOUND, State.DEGRADED, send, retry)), context);
        state = state.apply(update(1, 3), context);
        assertEquals(retry, state.degradedUntil(a, Directions.SEND, clock.now(), context.capacity));
        // A policy revision invalidates it.
        assertEquals(0, state.degradedUntil(a, Directions.SEND, clock.now(), capacity(2, true)));
        // Healthy evidence clears it.
        var healthy = state.apply(update(1, 4, new Qualification("a", Direction.OUTBOUND, State.HEALTHY, send, null)), context);
        assertEquals(0, healthy.degradedUntil(a, Directions.SEND, clock.now(), context.capacity));
        // A new generation clears everything and may restart the sequence.
        var fresh = state.apply(update(2, 1), context);
        assertEquals(0, fresh.degradedUntil(a, Directions.SEND, clock.now(), context.capacity));

        // Evidence-based degradation ends with its member.
        state = fresh.apply(update(2, 2, new Qualification("a", Direction.OUTBOUND, State.DEGRADED, send, null)), context);
        assertEquals(0, state.degradedUntil(a, Directions.SEND, clock.now(), capacity(1, false)));
    }

    private SessionController controller() {
        var options = SessionController.Options.builder(UUID.randomUUID().toString(),
                List.of(candidate("a", 0), candidate("b", 0), candidate("c", 1)))
                .clockDomain(clock.domain()).build();
        return new SessionController(options);
    }

    /** A degraded candidate ranks after the others of its stage and tier, never across tiers. */
    @Test void aDegradedCandidateRanksLastWithinItsTier() {
        try (var controller = controller()) {
            var ids = List.of("a", "b", "c");
            var order = controller.ranked(ids, false, clock.now(), Set.of(), Set.of("a")).stream()
                    .map(Candidate::id).toList();
            assertEquals(List.of("b", "a", "c"), order);
            order = controller.ranked(ids, true, clock.now(), Set.of("a"), Set.of("a")).stream()
                    .map(Candidate::id).toList();
            assertEquals(List.of("b", "a", "c"), order, "before the anchor");
        }
    }

    /** An ordinary start waits for the degradation's end as cooling, before a peer retry; recovery ignores it. */
    @Test void degradationGatesOnlyOrdinaryStartsAsCooling() {
        try (var controller = controller()) {
            var a = controller.candidate("a");
            long until = clock.now() + Duration.ofMinutes(1).toNanos();
            var gate = controller.planGate(a, false, Long.MAX_VALUE, 0, until);
            assertEquals(CarrierCache.Suppression.COOLING, gate.reason());
            assertEquals(until, gate.next());
            assertNull(controller.planGate(a, true, Long.MAX_VALUE, 0, until).reason(), "recovery: ranking only");
            controller.retryAfter(a, Duration.ofMinutes(5));
            gate = controller.planGate(a, false, Long.MAX_VALUE, 0, until);
            assertEquals(CarrierCache.Suppression.COOLING, gate.reason(), "position 4, before the peer retry");
            assertEquals(clock.now() + Duration.ofMinutes(5).toNanos(), gate.next(), "the latest failing gate");
        }
    }

    /** The degradation is checked again at opener entry. */
    @Test void openerEntryChecksTheDegradation() {
        try (var controller = controller()) {
            long[] until = {0};
            var a = controller.candidate("a");
            var attempt = controller.cache.acquire(a.cacheKey(), a.kind(), a.variant(), false, new CarrierCache.HostGates() {
                @Override public long dialAfter() { return 0; }
                @Override public long degradedUntil() { return until[0]; }
            }, Long.MAX_VALUE).attempt();
            assertNotNull(attempt);
            until[0] = clock.now() + 1;
            assertEquals(CarrierCache.Suppression.COOLING, attempt.startReason());
            attempt.close();
        }
    }

    /** A managed growth start of a degraded candidate blocks as cooling until the degradation ends. */
    @Test void aManagedGrowthWaitsForTheDegradationAsCooling() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 3))) {
            var opened = new java.util.concurrent.CompletableFuture<String>();
            CarrierOpener opener = request -> {
                opened.complete("a");
                throw new java.io.IOException("not dialed");
            };
            var a = Candidate.builder("a", KIND, opener).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
            try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(a)).build());
                 var control = controller.manage(fixture.client, target(1, 0), ManageOptions.DEFAULT)) {
                var real = fixture.client.membership().capacity();
                long retry = controller.clock().now() + Duration.ofHours(1).toNanos();
                var context = new Context() {
                    @Override public long binding() { return control.generation(); }
                    @Override public long now() { return controller.clock().now(); }
                    @Override public CapacitySnapshot capacity() {
                        return new CapacitySnapshot(0, real.policyRevision(), real.authGeneration(), 0, Directions.BOTH,
                                Directions.BOTH, Directions.BOTH, CandidateEligibilityTest.capacity(0, true).members(), 64,
                                0, 0, 0, 0, 0, 0, CapacityLimits.defaults(), Map.of());
                    }
                };
                var evidence = new SessionTarget.QualityInput(control.generation(), 1, MEMBER, PIPE, Direction.OUTBOUND, 1,
                        SessionTarget.QualityInput.Field.LOSS, 1, context.now(), retry, null, 0);
                var degraded = CandidateEligibility.NONE.apply(update(1, 1,
                        new Qualification("a", Direction.OUTBOUND, State.DEGRADED, evidence, retry)), context);
                var field = SessionControl.class.getDeclaredField("eligibility");
                field.setAccessible(true);
                field.set(control, degraded);
                control.setTarget(target(2, 1));
                var blocked = SessionTestSupport.observe(control, view -> view.targetRevision() == 2
                        && view.blocked() == SessionControl.Blocking.COOLING);
                assertEquals(retry, blocked.nextRetry());
                assertFalse(opened.isDone(), "no start while degraded");
            }
        }
    }

    private static SessionTarget target(long revision, int members) {
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("group",
                List.of(SessionTarget.Quota.builder("quota").count(members).directions(Directions.BOTH).candidates(List.of("a")).build()),
                SessionTarget.Rotation.NONE, 1))).build();
    }
}
