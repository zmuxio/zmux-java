package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CarrierKind;
import io.zmux.Directions;
import io.zmux.ManualClock;
import io.zmux.PipeOptions;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The once-per-opportunity rule of start suppressions: counted in one place, the key owner's counter,
 * keyed by (key, demand owner, opportunity); the demand owners only name their opportunities.
 */
@Timeout(30)
class StartSuppressionTest {
    private static final Candidate X = Candidate.builder("x", CarrierKind.QUIC, request -> { throw new java.io.IOException("not dialed"); }).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();

    private static long count(SessionController controller, CarrierCache.Suppression reason) {
        return controller.cache.retryMetrics("x", CarrierKind.QUIC, "").suppressions().getOrDefault(SessionControl.Blocking.of(reason), 0L);
    }

    private static void block(SessionController.Owner owner) {
        owner.suppressDue(new SessionController.BlockedStart(X, CarrierCache.Suppression.DIAL_AFTER, null));
    }

    /** Rescans add nothing; a start, a plan change and another demand owner each open a new opportunity. */
    @Test void oncePerOpportunity() throws Exception {
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X)).build())) {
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
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X)).build())) {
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
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X)).build())) {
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
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE, 1))).replace(replace).build();
    }

    /** The successor's first blocked start after a takeover from a target {@code from} to {@code to}: suppressions. */
    private static long afterTakeover(SessionTarget from, SessionTarget to) throws Exception {
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X)).build())) {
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
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X)).build())) {
            var a = controller.new Owner();
            a.suppressWaiting(X, 2);
            a.suppressWaiting(X, 2);
            assertEquals(2, count(controller, CarrierCache.Suppression.ALREADY_IN_FLIGHT));
            a.started(SessionController.key(X));
            a.suppressWaiting(X, 1);
            assertEquals(3, count(controller, CarrierCache.Suppression.ALREADY_IN_FLIGHT));
        }
    }

    /** Failure publication may wake the planner before the sampler commits the next recovery deadline. */
    @Test void theFailingOwnerWaitsForItsDrawBeforeCountingTheNextStart() throws Exception {
        var clock = ManualClock.host();
        var entered = new CompletableFuture<Void>();
        var draw = new CompletableFuture<Double>();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, clock.domain(), () -> {
            entered.complete(null);
            return draw.join();
        });
        var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X))
                .clockDomain(clock.domain()).cache(cache).build();
        try (var controller = new SessionController(options)) {
            var owner = controller.new Owner();
            var other = controller.new Owner();
            owner.recoveryDemand(java.util.Set.of(X));
            other.recoveryDemand(java.util.Set.of(X));
            long cutoff = clock.now() + Duration.ofMillis(400).toNanos();
            var released = new CompletableFuture<Void>();
            var unwatch = cache.observeChanges(() -> {
                if (!cache.keyState("x", CarrierKind.QUIC, "").inFlight()) released.complete(null);
            });
            try (var lease = owner.acquire(X, true, 1, false, () -> 0, cutoff).lease()) {
                assertTrue(lease.start());
                lease.hostReturned();
                var failed = new Attempt.Result(1, 1, 1, Attempt.Disposition.DIAL_FAILED, null, List.of(), new java.io.IOException());
                lease.settle(failed, false, false, clock.now(), null);
                entered.get(5, TimeUnit.SECONDS);
                owner.suppressDue(X, SessionControl.Blocking.DIAL_AFTER, 0, cutoff);
                assertEquals(0, count(controller, CarrierCache.Suppression.DIAL_AFTER));
                other.suppressDue(X, SessionControl.Blocking.IN_FLIGHT, 0, cutoff);
                assertEquals(1, count(controller, CarrierCache.Suppression.ALREADY_IN_FLIGHT));
                draw.complete(1.0);
                released.get(5, TimeUnit.SECONDS);
                assertEquals(Duration.ofSeconds(1), cache.retryMetrics("x", CarrierKind.QUIC, "").recoverySampled());
                clock.advance(cutoff - 1);
                owner.suppressDue(X, SessionControl.Blocking.DIAL_AFTER, 0, cutoff);
                assertEquals(0, count(controller, CarrierCache.Suppression.DIAL_AFTER));
                var before = controller.gate(X, true, cutoff, cutoff * 2);
                assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, before.reason());
                clock.advance(cutoff);
                // A rescan that crossed the cutoff cannot turn a scheduled wait into a suppression.
                owner.suppressDue(X, SessionControl.Blocking.of(before.reason()), 0, cutoff);
                assertEquals(0, count(controller, CarrierCache.Suppression.RECOVERY_WAIT));
                owner.suppressDue(X, SessionControl.Blocking.DIAL_AFTER, 0, cutoff);
                owner.suppressDue(X, SessionControl.Blocking.DIAL_AFTER, 0, cutoff);
                assertEquals(1, count(controller, CarrierCache.Suppression.DIAL_AFTER));
            } finally {
                draw.complete(1.0);
                unwatch.run();
            }
        }
    }

    /**
     * A race stagger is a scheduled delay like the recovery wait: a recovery start held only by it is not due and
     * counts nothing; once the stagger passes, its blocked start counts.
     */
    @Test void aRecoveryStartHeldByItsStaggerIsNotSuppressed() throws Exception {
        var clock = new ManualClock();
        var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X))
                .clockDomain(clock.domain()).build();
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
        var clock = new ManualClock();
        var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X))
                .clockDomain(clock.domain()).build();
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
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(X)).build())) {
            controller.retryAfter(X, java.time.Duration.ofMinutes(1));
            var admission = controller.new Owner().acquire(X, false, 1, false, () -> 0, io.zmux.internal.core.Time.NEVER);
            assertEquals(SessionControl.Blocking.PEER_RETRY, admission.blocked());
        }
    }
}
