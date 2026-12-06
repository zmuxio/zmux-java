package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The once-per-opportunity rule of start suppressions: counted in one place, the key owner's counter,
 * keyed by (key, demand owner, opportunity); the demand owners only name their opportunities.
 */
@Timeout(30)
class StartSuppressionTest {
    private static final SessionController.Candidate X = new SessionController.Candidate("x", "x", CarrierKind.QUIC, "", 0,
            false, false, List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())),
            (setup, request) -> { throw new java.io.IOException("not dialed"); });

    private static long count(SessionController controller, CarrierCache.Suppression reason) {
        return controller.cache.retryMetrics("x", CarrierKind.QUIC, "").suppressions().getOrDefault(SessionControl.Blocking.of(reason), 0L);
    }

    private static void block(SessionController.Owner owner) {
        owner.suppressDue(new SessionController.BlockedStart(X, CarrierCache.Suppression.DIAL_AFTER, null));
    }

    /** Rescans add nothing; a start, a plan change and another demand owner each open a new opportunity. */
    @Test void oncePerOpportunity() throws Exception {
        try (var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(X)))) {
            var a = controller.new Owner();
            var b = controller.new Owner();
            a.prepare(1);
            block(a);
            block(a);
            assertEquals(1, count(controller, CarrierCache.Suppression.DIAL_AFTER), "a rescan counted again");
            block(b);
            assertEquals(2, count(controller, CarrierCache.Suppression.DIAL_AFTER), "another demand owner is its own");
            a.prepare(1);
            block(a);
            assertEquals(2, count(controller, CarrierCache.Suppression.DIAL_AFTER), "an unchanged plan opened an opportunity");
            a.started(SessionController.key(X));
            block(a);
            assertEquals(3, count(controller, CarrierCache.Suppression.DIAL_AFTER), "the key's start ends its opportunity");
            a.prepare(2);
            block(a);
            block(a);
            assertEquals(4, count(controller, CarrierCache.Suppression.DIAL_AFTER), "a plan change opens a new opportunity");
        }
    }

    /** Counters are keyed by the spec's closed blocking names, never by internal reasons. */
    @Test void countersUseSpecNames() throws Exception {
        try (var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(X)))) {
            var owner = controller.new Owner();
            for (var reason : List.of(CarrierCache.Suppression.ALREADY_IN_FLIGHT, CarrierCache.Suppression.STALE,
                    CarrierCache.Suppression.COVERAGE)) {
                owner.prepare(reason.ordinal() + 1L);
                owner.suppressDue(new SessionController.BlockedStart(X, reason, null));
            }
            var counted = controller.cache.retryMetrics("x", CarrierKind.QUIC, "").suppressions();
            assertEquals(java.util.Map.of(SessionControl.Blocking.IN_FLIGHT, 1L, SessionControl.Blocking.STALE_TARGET, 1L,
                    SessionControl.Blocking.NO_ELIGIBLE_CANDIDATE, 1L), counted);
            assertEquals(java.util.Set.of("in_flight", "stale_target", "no_eligible_candidate"),
                    counted.keySet().stream().map(b -> b.reason().orElseThrow()).collect(java.util.stream.Collectors.toSet()));
        }
    }

    /** The controller's own blocks are counted each under the reason the snapshot names: none merge into another. */
    @Test void controllerBlocksAreCountedUnmerged() throws Exception {
        try (var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(X)))) {
            var owner = controller.new Owner();
            var reasons = List.of(SessionControl.Blocking.BLOCKED_EXECUTION, SessionControl.Blocking.BLOCKED_CLEANUP,
                    SessionControl.Blocking.QUEUE_FULL, SessionControl.Blocking.OWNER_CLOSED,
                    SessionControl.Blocking.STALE_DECISION, SessionControl.Blocking.BLOCKED_CAPACITY);
            for (var reason : reasons) {
                owner.prepare(reason.ordinal() + 1L);
                owner.suppressDue(X, reason, 0);
            }
            var counted = controller.cache.retryMetrics("x", CarrierKind.QUIC, "").suppressions();
            var expected = new java.util.EnumMap<SessionControl.Blocking, Long>(SessionControl.Blocking.class);
            for (var reason : reasons) expected.put(reason, 1L);
            assertEquals(expected, counted);
        }
    }

    private static SessionTarget target(long revision, int count, List<SessionTarget.Replacement> replace) {
        var quota = SessionTarget.Quota.builder("q").count(count).directions(Directions.BOTH).candidates(List.of("x")).build();
        return new SessionTarget(revision, List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE)), replace);
    }

    /** The successor's first blocked start after a takeover from a target {@code from} to {@code to}: suppressions. */
    private static long afterTakeover(SessionTarget from, SessionTarget to) throws Exception {
        try (var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(X)))) {
            var previous = controller.new Owner();
            previous.prepare(from.revision());
            block(previous);
            var next = controller.new Owner();
            next.inheritOpportunities(previous, from, to);
            next.prepare(to.revision());
            block(next);
            return count(controller, CarrierCache.Suppression.DIAL_AFTER);
        }
    }

    /**
     * A takeover keeps the opportunities, no new one opening at the cut, only while the successor keeps the groups
     * and the replace policy: a change of either starts new opportunities.
     */
    @Test void aTakeoverKeepsTheOpportunityOnlyWithTheSameGroupsAndReplace() throws Exception {
        assertEquals(1, afterTakeover(target(1, 2, List.of()), target(2, 2, List.of())), "same groups and replace");
        assertEquals(2, afterTakeover(target(1, 2, List.of()), target(2, 3, List.of())), "groups changed");
        var replace = List.of(new SessionTarget.Replacement("r", java.util.Set.of(), 0, List.of()));
        assertEquals(2, afterTakeover(target(1, 2, List.of()), target(2, 2, replace)), "replace changed");
    }

    /** Starts that wait at once behind one attempt count one each, once; the next attempt counts them again. */
    @Test void waitingStartsCountOncePerAttempt() throws Exception {
        try (var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(X)))) {
            var a = controller.new Owner();
            a.suppressWaiting(X, 2);
            a.suppressWaiting(X, 2);
            assertEquals(2, count(controller, CarrierCache.Suppression.ALREADY_IN_FLIGHT));
            a.started(SessionController.key(X));
            a.suppressWaiting(X, 1);
            assertEquals(3, count(controller, CarrierCache.Suppression.ALREADY_IN_FLIGHT));
        }
    }

    /**
     * A race stagger is a scheduled delay like the recovery wait: a recovery start held only by it is not due and
     * counts nothing; once the stagger passes, its blocked start counts.
     */
    @Test void aRecoveryStartHeldByItsStaggerIsNotSuppressed() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(X))
                .withClockDomain(SessionControllerTest.domain(clock));
        try (var controller = new SessionController(options)) {
            var a = controller.new Owner();
            a.recoveryDemand(java.util.Set.of(X));
            a.recoveryStagger(clock.now() + BootstrapRace.STAGGER_NANOS);
            block(a);
            assertEquals(0, count(controller, CarrierCache.Suppression.DIAL_AFTER), "the stagger is no suppression");
            clock.advance(java.time.Duration.ofNanos(BootstrapRace.STAGGER_NANOS));
            block(a);
            assertEquals(1, count(controller, CarrierCache.Suppression.DIAL_AFTER), "a due start counts");
        }
    }

    /**
     * The gates in the contract's order: a peer retry (peer_retry) comes before a host dial-after, so a start blocked by
     * both reports peer_retry and counts under it, and its next start is the later of the two times.
     */
    @Test void aStartBlockedByTwoGatesReportsTheFirstAndWaitsForTheLatest() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(X))
                .withClockDomain(SessionControllerTest.domain(clock));
        try (var controller = new SessionController(options)) {
            controller.retryAfter(X, java.time.Duration.ofSeconds(10));
            long dialAfter = clock.now() + java.time.Duration.ofSeconds(20).toNanos();
            var gate = controller.gate(X, false, io.zmux.internal.core.Time.NEVER, dialAfter);
            assertEquals(CarrierCache.Suppression.PEER_RETRY, gate.reason());
            assertEquals(dialAfter, gate.next());
            var owner = controller.new Owner();
            var admission = owner.acquire(X, false, 1, false, () -> dialAfter, io.zmux.internal.core.Time.NEVER);
            assertEquals(SessionControl.Blocking.PEER_RETRY, admission.blocked());
            assertEquals(1, count(controller, CarrierCache.Suppression.PEER_RETRY));
            assertEquals(0, count(controller, CarrierCache.Suppression.DIAL_AFTER));
        }
    }

    /** A start blocked by a peer retry alone is peer_retry, not a missing candidate. */
    @Test void aPeerRetryIsRetryNotNoEligibleCandidate() throws Exception {
        try (var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(X)))) {
            controller.retryAfter(X, java.time.Duration.ofMinutes(1));
            var admission = controller.new Owner().acquire(X, false, 1, false, () -> 0, io.zmux.internal.core.Time.NEVER);
            assertEquals(SessionControl.Blocking.PEER_RETRY, admission.blocked());
        }
    }
}
