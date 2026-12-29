package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CapacityChange;
import io.zmux.CapacityLimits;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.CarrierRetryException;
import io.zmux.ChangeRequest;
import io.zmux.Direction;
import io.zmux.Directions;
import io.zmux.DiscardProbe;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.Liveness;
import io.zmux.ManualClock;
import io.zmux.MemberId;
import io.zmux.MemberSpec;
import io.zmux.MultipathConfig;
import io.zmux.NoEligibleCandidateException;
import io.zmux.OpenRequest;
import io.zmux.PipeAuth;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduling;
import io.zmux.SessionEvent;
import io.zmux.SessionPolicy;
import io.zmux.SessionTestSupport;
import io.zmux.Timeouts;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static io.zmux.SessionTestSupport.awaitCapacity;

@Timeout(60)
class SessionControllerTest {
    /** Every failed recovery start advances the cadence, whatever its attribution; confirmation, cancellation and an end of need do not. */
    @Test void everyFailureOfARecoveryStartAdvancesTheCadence() {
        var failures = java.util.EnumSet.of(Attempt.Disposition.DIAL_FAILED, Attempt.Disposition.HOOK_FAILED,
                Attempt.Disposition.DEADLINE, Attempt.Disposition.JOIN_REFUSED, Attempt.Disposition.CONFIRMATION_FAILED);
        for (var disposition : Attempt.Disposition.values()) {
            assertEquals(failures.contains(disposition), SessionControl.recoveryFailed(disposition), disposition.name());
        }
    }

    @Test void qualityDecisionRequiresTheObservedGeneration() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(clock,
                SessionTestSupport.configBuilder(loops, 4).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()).build());
             var controller = new SessionController(SessionController.Options.builder("quality-input", List.of()).clockDomain(domain).build());
             var control = controller.manage(fixture.client, SessionTarget.builder(0).build(), ManageOptions.DEFAULT)) {
            var cap = fixture.client.membership().capacity();
            var member = cap.members().getFirst();
            var path = member.paths().getFirst();
            long generation = path.health().send().evidenceGeneration();
            var bad = new SessionTarget.QualityInput(control.snapshot().generation(), 0, member.id(), path.pipe(),
                    Direction.OUTBOUND, generation + 1, SessionTarget.QualityInput.Field.HEALTH, 0, 0, 0, null, 0);
            var replace = new SessionTarget.Replacement("quality", Set.of(member.id()), 0, List.of(bad));
            assertThrows(SessionController.StaleDecisionException.class,
                    () -> control.setTarget(SessionTarget.builder(1).replace(List.of(replace)).build()));
            assertEquals(0, control.snapshot().targetRevision());

        }
    }

    @Test void releaseAndTakeoverCompareTheExactHandle() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4));
             var first = new SessionController(SessionController.Options.builder("handoff-a", List.of()).build());
             var second = new SessionController(SessionController.Options.builder("handoff-b", List.of()).build())) {
            var target = SessionTarget.builder(0).build();
            var original = first.manage(fixture.client, target, ManageOptions.DEFAULT);
            assertThrows(IllegalArgumentException.class, () -> first.takeOver(original, target, ManageOptions.DEFAULT));
            var next = second.takeOver(original, target, ManageOptions.DEFAULT);
            assertEquals(original.generation(), next.snapshot().predecessor());
            assertEquals(original.generation() + 1, next.generation());
            assertThrows(SessionController.StaleBindingException.class, original::release);
            assertThrows(SessionController.StaleBindingException.class, () -> first.takeOver(original, target, ManageOptions.DEFAULT));
            next.release();
            var again = first.manage(fixture.client, target, ManageOptions.DEFAULT);
            assertEquals(next.generation() + 1, again.generation());
            assertNull(again.snapshot().predecessor());
            again.release();
        }
    }

    @Test void stableMemberRegistrationAndSubsequentSharedFaultRearmHealthReset() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var defaults = CarrierCache.Config.DEFAULT;
        var cache = new CarrierCache(defaults.withHealthReset(Duration.ofMillis(10)), domain);
        String key = "stable";
        var kind = CarrierKind.STREAMING;
        var candidate = Candidate.builder(key, kind, request -> { throw new AssertionError("unexpected opener"); }).canStart(false).layout(List.of(DUPLEX)).build();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(clock,
                SessionTestSupport.configBuilder(loops, 4)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .timeouts(Timeouts.builder().noMaxIdleTimeout().build()).build());
             var controller = new SessionController(SessionController.Options.builder("health-reset", List.of(candidate)).cache(cache).clockDomain(domain).build())) {
            var feedback = new MemberFeedback(controller, fixture.client);
            var id = new MemberId(17);
            cache.report(key, kind, "", CarrierCache.Outcome.FAILED);
            io.zmux.control.Ports.ACCESS.run(fixture.client, op -> {
                feedback.observe(new io.zmux.internal.core.SessionCapacity.MemberHealth(id, key, Directions.BOTH,
                        Directions.BOTH, Directions.BOTH, domain.now(), false, false, null));
                return null;
            });
            clock.advance(Duration.ofMillis(10));
            assertEquals(0, cache.score(key, kind, "").cooldownLevel());
            cache.report(key, kind, "", CarrierCache.Outcome.FAILED);
            clock.advance(Duration.ofMillis(1));
            cache.report(key, kind, "", CarrierCache.Outcome.SHORT_DROP);
            clock.advance(Duration.ofMillis(10).minusNanos(1));
            assertEquals(2, cache.score(key, kind, "").cooldownLevel());
            clock.advance(Duration.ofNanos(1));
            assertEquals(0, cache.score(key, kind, "").cooldownLevel());
            cache.report(key, kind, "", CarrierCache.Outcome.FAILED);
            io.zmux.control.Ports.ACCESS.run(fixture.client, op -> {
                feedback.observe(new io.zmux.internal.core.SessionCapacity.MemberHealth(id, key, Directions.BOTH,
                        Directions.SEND, Directions.SEND, domain.now(), false, false, null));
                feedback.close();
                return null;
            });
            clock.advance(Duration.ofMillis(10));
            assertEquals(1, cache.score(key, kind, "").cooldownLevel());
        }
    }

    /** A rekey is atomic and moves only the key of future decisions. */
    @Test void rekeyCandidatesValidatesAtomically() throws Exception {
        var kind = CarrierKind.STREAMING;
        var one = Candidate.builder("one", kind, request -> { throw new AssertionError("unexpected opener"); }).cacheKey("old-one").canStart(false).layout(List.of(DUPLEX)).build();
        var two = Candidate.builder("two", kind, request -> { throw new AssertionError("unexpected opener"); }).cacheKey("old-two").canStart(false).layout(List.of(DUPLEX)).build();
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(one, two)).build())) {
            assertThrows(NoEligibleCandidateException.class, () -> controller.rekeyCandidates(Map.of("one", "new-one", "missing", "x")));
            assertThrows(IllegalArgumentException.class, () -> controller.rekeyCandidates(Map.of("one", "new-one", "two", "")));
            assertEquals("old-one", controller.candidate("one").cacheKey());
            assertEquals("old-two", controller.candidate("two").cacheKey());
            controller.rekeyCandidates(Map.of("one", "new-one"));
            assertEquals("new-one", controller.candidate("one").cacheKey());
            assertEquals("old-two", controller.candidate("two").cacheKey());
            assertEquals(List.of("one", "two"), controller.candidates().stream().map(Candidate::id).toList());
        }
    }

    /** A live member keeps the key it was attributed under: its feedback is charged there after a rekey. */
    @Test void rekeyedMemberFeedbackStaysOnItsOwnKey() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var kind = CarrierKind.STREAMING;
        var candidate = Candidate.builder("route", kind, request -> { throw new AssertionError("unexpected opener"); }).cacheKey("old").canStart(false).layout(List.of(DUPLEX)).build();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(clock,
                SessionTestSupport.configBuilder(loops, 4)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .timeouts(Timeouts.builder().noMaxIdleTimeout().build()).build());
             var controller = new SessionController(SessionController.Options.builder("rekey-feedback", List.of(candidate)).cache(cache).clockDomain(domain).build())) {
            var feedback = new MemberFeedback(controller, fixture.client);
            var id = new MemberId(17);
            io.zmux.control.Ports.ACCESS.run(fixture.client, op -> {
                feedback.observe(new io.zmux.internal.core.SessionCapacity.MemberHealth(id, "route", Directions.BOTH,
                        Directions.BOTH, Directions.BOTH, domain.now(), false, false, null));
                return null;
            });
            controller.rekeyCandidates(Map.of("route", "new"));
            clock.advance(Duration.ofMillis(1));
            io.zmux.control.Ports.ACCESS.run(fixture.client, op -> {
                feedback.observe(new io.zmux.internal.core.SessionCapacity.MemberHealth(id, "route", Directions.BOTH,
                        Directions.NONE, Directions.NONE, domain.now(), true, false, null));
                return null;
            });
            assertTrue(cache.score("old", kind, "").cooldownLevel() > 0, "the drop is charged to the member's own key");
            assertEquals(0, cache.score("new", kind, "").cooldownLevel());
            assertEquals(0, cache.score("new", kind, "").attempts());
        }
    }

    @Test void bootstrapAttributionSurvivesControllerReplacement() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var config = SessionTestSupport.config(loops, 4);
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            pair[0] = pair[0].withCarrier(CarrierKind.STREAMING).withVariant("original").withLabel("original route");
            try (var fixture = new SessionTestSupport.Fixture(config, pair)) {
                var session = fixture.client;
                var initial = session.membership().capacity().members().getFirst();
                CarrierOpener unused = request -> { throw new AssertionError("unexpected carrier open"); };
                var primary = Candidate.builder("primary", CarrierKind.STREAMING, unused).variant("original").canStart(false).layout(List.of(DUPLEX)).build();
                var other = Candidate.builder("other", CarrierKind.STREAMING, unused).variant("original").canStart(false).layout(List.of(DUPLEX)).build();
                try (var first = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(primary)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).build());
                     var second = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(primary, other)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).build())) {
                    var target = SessionTarget.builder(0).build();
                    try (var control = first.manage(session, target, ManageOptions.DEFAULT)) {
                        assertThrows(IllegalStateException.class, () -> second.manage(session, target, ManageOptions.builder().claim(new MemberClaim(primary.id(), List.of(PipeId.BOOTSTRAP))).build()));
                        assertEquals("", session.membership().capacity().members().getFirst().candidate());
                        control.release();
                        control.done().get(30, TimeUnit.SECONDS);
                    }
                    try (var control = first.manage(session, target, ManageOptions.builder().claim(new MemberClaim(primary.id(), List.of(PipeId.BOOTSTRAP))).build())) {
                        assertEquals(primary.id(), control.snapshot().capacity().members().getFirst().candidate());
                        control.release();
                        control.done().get(30, TimeUnit.SECONDS);
                    }
                    assertThrows(IllegalArgumentException.class, () -> second.manage(session, target, ManageOptions.builder().claim(new MemberClaim(other.id(), List.of(PipeId.BOOTSTRAP))).build()));
                    try (var control = second.manage(session, target, ManageOptions.builder().claim(new MemberClaim(primary.id(), List.of(PipeId.BOOTSTRAP))).build())) {
                        var member = control.snapshot().capacity().members().getFirst();
                        assertEquals(primary.id(), member.candidate());
                        assertEquals(initial.id(), member.id());
                        assertEquals(initial.pipes(), member.pipes());
                        assertEquals(initial.expected(), member.expected());
                        assertEquals(initial.covered(), member.covered());
                        var stats = session.pipes().getFirst().stats().orElseThrow();
                        assertEquals("original route", stats.label());
                        assertEquals(CarrierKind.STREAMING, stats.carrier());
                        assertEquals("original", stats.variant());
                    }
                }
            }
        }
    }

    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());

    @Test void aPreparedBackupCanBootstrapWhileTheFirstOpenerStillHoldsItsExecutionSlot() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(config))) {
                var firstEntered = new CompletableFuture<Void>();
                var releaseFirst = new CompletableFuture<Void>();
                var rejected = new DiscardProbe();
                var first = Candidate.builder("first", CarrierKind.STREAMING, request -> {
                            firstEntered.complete(null);
                            releaseFirst.join();
                            return new CarrierOpener.Opened(List.of(rejected.carrier()));
                        }).layout(List.of(DUPLEX)).build();
                var backup = Candidate.builder("backup", CarrierKind.STREAMING, request -> {
                            firstEntered.join();
                            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                            listener.adapter().handle(pair[1], JoinHint.inBand(null));
                            return new CarrierOpener.Opened(List.of(pair[0]));
                        }).tier(1).layout(List.of(DUPLEX)).build();
                var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(first, backup)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45))).build();
                var controller = new SessionController(options);
                try {
                    try (var session = controller.open(config, SessionTarget.builder(0).build()).session();
                         var peer = listener.accept(Duration.ofSeconds(30))) {
                        assertNotNull(peer);
                        controller.close();
                        assertFalse(controller.done().isDone());
                        assertThrows(IllegalStateException.class, () -> new SessionController(options));
                        assertFalse(session.isClosed());
                    } finally {
                        releaseFirst.complete(null);
                    }
                    rejected.await();
                    controller.done().get(30, TimeUnit.SECONDS);
                } finally {
                    controller.close();
                }
            }
        }
    }

    @Test void aNewTargetDiscardsLateCarriersAndPreservesTheOnlyReceiveDirection() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(3)
                            .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).resumeTimeout(Duration.ofMinutes(2)).build()).build();
            try (var fixture = new SessionTestSupport.Fixture(config)) {
                var session = fixture.client;
                var receive = new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults());
                var before = session.membership().capacity();
                var request = ChangeRequest.builder(before.policyRevision(), before.observed(), Duration.ofMinutes(1)).add(List.of(new MemberSpec("old", List.of(receive)))).build();
                MemberId original;
                try (var addition = session.membership().beginChange(request)) {
                    var attempt = addition.startMember(0, open -> {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    });
                    var result = attempt.completion().get(30, TimeUnit.SECONDS);
                    assertEquals(Attempt.Disposition.CONFIRMED, result.disposition(), () -> String.valueOf(result.error()));
                    assertEquals(CapacityChange.Status.COMMITTED, addition.commit().status());
                    original = result.member();
                }
                session.pipes().getFirst().abort();
                awaitCapacity(session, view -> view.covered() == Directions.RECEIVE);
                var entered = new CompletableFuture<Void>();
                var cancelled = new CompletableFuture<Void>();
                var returnCarrier = new CompletableFuture<Void>();
                var recoveryEntered = new CompletableFuture<Void>();
                var returnRecovery = new CompletableFuture<Void>();
                var openers = new java.util.concurrent.atomic.AtomicInteger();
                var discarded = new DiscardProbe();
                var recoveryDiscarded = new DiscardProbe();
                var old = Candidate.builder("old", CarrierKind.STREAMING, open -> { throw new AssertionError("old member is already present"); }).canStart(false).layout(List.of(receive)).build();
                var replacement = Candidate.builder("extra", CarrierKind.QUIC, open -> {
                            if (openers.incrementAndGet() == 1) {
                                var registration = open.setup().onCancel(() -> cancelled.complete(null));
                                try {
                                    entered.complete(null);
                                    returnCarrier.join();
                                    return new CarrierOpener.Opened(List.of(discarded.carrier()));
                                } finally {
                                    registration.close();
                                }
                            }
                            recoveryEntered.complete(null);
                            returnRecovery.join();
                            return new CarrierOpener.Opened(List.of(recoveryDiscarded.carrier()));
                        }).canStart(false).layout(List.of(DUPLEX)).build();
                var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(old, replacement)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1).withAttemptTimeout(Duration.ofMinutes(1))).build();
                var desired = SessionTarget.builder(1).groups(target(1, 1).groups()).replace(List.of(new SessionTarget.Replacement("replace", Set.of(original), 0, List.of()))).build();
                var controller = new SessionController(options);
                try (controller) {
                    try (var control = controller.manage(session, desired, ManageOptions.DEFAULT)) {
                        try {
                            entered.get(30, TimeUnit.SECONDS);
                            control.setTarget(SessionTarget.builder(2).groups(List.of(new SessionTarget.Group("group",
                                    List.of(SessionTarget.Quota.builder("quota").count(1).directions(Directions.RECEIVE).candidates(List.of("old")).build()), SessionTarget.Rotation.NONE, 1))).build());
                            cancelled.get(30, TimeUnit.SECONDS);
                        } finally {
                            returnCarrier.complete(null);
                        }
                        // Quotas govern planned changes. Recovery can still use extra for the missing send direction.
                        recoveryEntered.get(30, TimeUnit.SECONDS);
                        discarded.await();
                        var current = session.membership().capacity();
                        assertEquals(Directions.RECEIVE, current.covered());
                        assertTrue(current.members().stream().anyMatch(member -> member.id().equals(original)
                                && member.covered() == Directions.RECEIVE));
                        assertTrue(current.members().stream().noneMatch(member -> member.candidate().equals("extra")));
                    } finally {
                        returnRecovery.complete(null);
                    }
                }
                controller.done().get(30, TimeUnit.SECONDS);
                assertEquals(2, openers.get());
                discarded.await();
                recoveryDiscarded.await();
            }
        }
    }

    @Test void theOwnerDeadlineFinishesTheAttemptBeforeItsOpenerAndIoLifetime() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .timeouts(Timeouts.builder().noMaxIdleTimeout().build())
                    .scheduling(Scheduling.builder().liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build()).build();
            try (var fixture = new SessionTestSupport.Fixture(config)) {
                var session = fixture.client;
                var capacity = session.membership().capacity();
                var request = ChangeRequest.builder(capacity.policyRevision(), capacity.observed(), Duration.ofMinutes(1)).add(List.of(new MemberSpec("late", List.of(DUPLEX)))).build();
                var discarded = new DiscardProbe();
                var entered = new CompletableFuture<Void>();
                var proceed = new CompletableFuture<Void>();
                try (var change = session.membership().beginChange(request)) {
                    var attempt = change.startMember(0, open -> {
                        entered.complete(null);
                        proceed.join();
                        return new CarrierOpener.Opened(List.of(discarded.carrier()));
                    });
                    try {
                        entered.get(30, TimeUnit.SECONDS);
                        io.zmux.control.Ports.ACCESS.driver(session).loop().advanceTimersForTests(request.timeout().toNanos()).get(30, TimeUnit.SECONDS);
                        var result = attempt.completion().get(30, TimeUnit.SECONDS);
                        assertEquals(Attempt.Disposition.DEADLINE, result.disposition());
                        assertFalse(attempt.released().isDone());
                        change.done().get(30, TimeUnit.SECONDS);
                    } finally {
                        proceed.complete(null);
                    }
                    discarded.await();
                    attempt.released().get(30, TimeUnit.SECONDS);
                    assertEquals(Attempt.Disposition.DEADLINE, attempt.snapshot().result().disposition());
                }
            }
        }
    }

    @Test void aConfirmedRecoveryWithdrawsTheAlternateWhileItsOpenerIsStillRunning() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build())) {
            var confirmWinner = new CompletableFuture<Void>();
            var alternateEntered = new CompletableFuture<Void>();
            var alternateCancelled = new CompletableFuture<Void>();
            var returnAlternates = new CompletableFuture<Void>();
            var first = Candidate.builder("winner", CarrierKind.STREAMING, request -> {
                        confirmWinner.join();
                        return SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io).open(request);
                    }).canStart(false).layout(List.of(DUPLEX)).build();
            var alternate = Candidate.builder("alternate", CarrierKind.STREAMING, request -> {
                        var registration = request.setup().onCancel(() -> alternateCancelled.complete(null));
                        try {
                            alternateEntered.complete(null);
                            returnAlternates.join();
                            return new CarrierOpener.Opened(List.of());
                        } finally {
                            registration.close();
                        }
                    }).tier(1).canStart(false).layout(List.of(DUPLEX)).build();
            var quota = SessionTarget.Quota.builder("recovery").count(1).directions(Directions.BOTH).candidates(List.of(first.id(), alternate.id())).build();
            var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("recovery", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(first, alternate)).build();
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.NONE);
            try (var controller = new SessionController(options); var control = controller.manage(fixture.client, target, ManageOptions.DEFAULT)) {
                try {
                    alternateEntered.get(5, TimeUnit.SECONDS);
                    confirmWinner.complete(null);
                    alternateCancelled.get(5, TimeUnit.SECONDS);
                    assertEquals(Directions.BOTH, fixture.client.membership().capacity().covered());
                } finally {
                    control.release();
                    confirmWinner.complete(null);
                    returnAlternates.complete(null);
                }
            }
        }
    }

    @Test void sendConfirmationKeepsTheDuplexAlternative() {
        var need = new SessionControl.RecoveryNeed(Directions.BOTH);
        assertTrue(need.includes(Directions.SEND));
        assertTrue(need.includes(Directions.BOTH));

        need.confirmed(Directions.SEND);
        assertEquals(Directions.RECEIVE, need.missing());
        assertTrue(need.includes(Directions.BOTH));
        assertFalse(need.includes(Directions.SEND));

        need.confirmed(Directions.BOTH);
        assertEquals(Directions.NONE, need.missing());
        assertFalse(need.includes(Directions.BOTH));
    }

    @Test void ownerRechecksRecoveryBeforeAReleasedOpenerCanWriteJoin() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build())) {
            var session = fixture.client;
            SessionTestSupport.leaveReceiveOnly(fixture);
            var returned = new CompletableFuture<Void>();
            var entered = new CompletableFuture<OpenRequest>();
            var carrier = new DiscardProbe();
            try (var recovery = SessionTestSupport.change(session, member("recovery", Directions.SEND), Set.of())) {
                var attempt = ((Transaction) recovery).startControllerMember(0, request -> {
                    entered.complete(request);
                    returned.join();
                    return new CarrierOpener.Opened(List.of(carrier.carrier()));
                }, Directions.SEND, Attempt.Cause.RECOVERY);
                try {
                    assertEquals(Directions.SEND, entered.get(30, TimeUnit.SECONDS).need());
                    SessionTestSupport.add(fixture, member("backup", Directions.SEND));
                    awaitCapacity(session, capacity -> capacity.covered() == Directions.BOTH);
                } finally {
                    returned.complete(null);
                }
                assertEquals(Attempt.Disposition.NO_LONGER_NEEDED, attempt.completion().get(30, TimeUnit.SECONDS).disposition());
                carrier.await();
                attempt.released().get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Test void aNewTopologyRevisionAdmitsRecoveryWithoutChargingTheExcludedCandidate() throws Exception {
        String key = "route";
        var cache = new CarrierCache();
        var limits = CapacityLimits.defaults().withSteadyAttachments(4);
        var denied = SessionPolicy.defaults().withRevision(1).withLimits(limits).withTopology(Map.of(key, Directions.NONE));
        var entered = new CompletableFuture<OpenRequest>();
        var release = new CompletableFuture<Void>();
        var candidate = Candidate.builder(key, CarrierKind.STREAMING, request -> {
                    entered.complete(request);
                    release.join();
                    return new CarrierOpener.Opened(List.of(), new java.io.IOException("fixture stopped"));
                }).canStart(false).layout(member(key, Directions.SEND).attachments()).build();
        var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).choice(SessionController.Choice.D160).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).cache(cache).build();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, limits.steadyAttachments()).multipath(SessionTestSupport.paths(limits.steadyAttachments()).resumeTimeout(Duration.ofMinutes(2)).steadyAttachments(denied.limits().steadyAttachments()).joinHeadroom(denied.limits().joinHeadroom()).topology(denied.topology()).revision(denied.revision()).stabilityHold(denied.stabilityHold()).build()).build());
             var controller = new SessionController(options)) {
            SessionTestSupport.leaveReceiveOnly(fixture);
            try (var control = controller.manage(fixture.client, SessionTestSupport.sendRecoveryTarget(key), ManageOptions.DEFAULT)) {
                var blocked = SessionTestSupport.observe(control, view -> view.blocked() != SessionControl.Blocking.NONE);
                assertEquals(SessionControl.Blocking.UNAUTHORIZED, blocked.blocked());
                assertEquals(0, blocked.capacity().reserved());
                assertTrue(blocked.attempts().isEmpty());
                assertFalse(entered.isDone());
                var score = cache.score(key, candidate.kind(), candidate.variant());
                assertEquals(0, score.attempts());
                assertTrue(score.cooling().isEmpty());

                fixture.client.membership().setSessionPolicy(denied.withRevision(2).withTopology(Map.of(key, Directions.SEND)));
                var request = entered.get(30, TimeUnit.SECONDS);
                assertEquals(CarrierOpener.Stage.JOIN, request.stage());
                assertEquals(Directions.SEND, request.need());
                var admitted = SessionTestSupport.observe(control, view -> !view.attempts().isEmpty());
                assertEquals(List.of(request.attempt()), admitted.attempts());
                assertEquals(2, admitted.capacity().policyRevision());
            } finally {
                release.complete(null);
            }
        }
    }

    /**
     * One recovery opportunity counts only the blocked candidates ranked before the one it starts: x (tier 0, held by
     * the host's dial-after) counts, z (tier 2, the same) ranked after the started y does not.
     */
    @Test void aRecoveryCountsOnlyTheBlockedCandidatesRankedBeforeItsStart() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var started = new java.util.concurrent.CompletableFuture<Void>();
        var release = new java.util.concurrent.CompletableFuture<Void>();
        var layout = List.of(DUPLEX);
        CarrierOpener blockedOpener = request -> { throw new AssertionError("a blocked candidate opened"); };
        var x = Candidate.builder("x", CarrierKind.STREAMING, blockedOpener).canStart(false).layout(layout).build();
        var y = Candidate.builder("y", CarrierKind.STREAMING, request -> {
            started.complete(null);
            release.join();
            return new CarrierOpener.Opened(List.of());
        }).tier(1).canStart(false).layout(layout).build();
        var z = Candidate.builder("z", CarrierKind.STREAMING, blockedOpener).tier(2).canStart(false).layout(layout).build();
        var quota = SessionTarget.Quota.builder("both").count(1).directions(Directions.BOTH).candidates(List.of("x", "y", "z")).build();
        var group = new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE, 1);
        long later = clock.now() + Duration.ofHours(1).toNanos();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(clock,
                SessionTestSupport.configBuilder(loops, 4)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build());
             var controller = new SessionController(SessionController.Options.builder("ranked-suppression", List.of(x, y, z))
                     .cache(cache).clockDomain(domain).dialAfter(Map.of("x", later, "z", later)).build())) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, c -> c.covered() == Directions.NONE);
            try (var control = controller.manage(fixture.client, SessionTarget.builder(1).groups(List.of(group)).build(), ManageOptions.DEFAULT)) {
                started.get(10, TimeUnit.SECONDS);
                assertEquals(1, control.snapshot().generation());
                assertEquals(1, cache.retryMetrics("x", CarrierKind.STREAMING, "").suppressions()
                        .getOrDefault(SessionControl.Blocking.DIAL_AFTER, 0L), "x ranked before the start");
                assertEquals(0, cache.retryMetrics("z", CarrierKind.STREAMING, "").suppressions()
                        .getOrDefault(SessionControl.Blocking.DIAL_AFTER, 0L), "z ranked after the start");
            } finally {
                release.complete(null);
            }
        }
    }

    @Test void aRoundOfHookFailuresRetriesOnTheCadence() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var calls = new java.util.concurrent.LinkedBlockingQueue<String>();
        var layout = List.of(DUPLEX);
        var paths = new java.util.ArrayList<Candidate>();
        for (String key : List.of("p", "q")) {
            paths.add(Candidate.builder(key, CarrierKind.STREAMING, request -> { calls.add(key); throw new IllegalStateException("host callback"); }).canStart(false).layout(layout).build());
        }
        var quota = SessionTarget.Quota.builder("both").count(1).directions(Directions.BOTH).candidates(List.of("p", "q")).build();
        var group = new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE, 1);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(clock,
                SessionTestSupport.configBuilder(loops, 4)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build());
             var controller = new SessionController(SessionController.Options.builder("neutral-round", paths).cache(cache).clockDomain(domain).build())) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, c -> c.covered() == Directions.NONE);
            try (var control = controller.manage(fixture.client, SessionTarget.builder(1).groups(List.of(group)).build(), ManageOptions.DEFAULT)) {
                assertEquals("p", calls.poll(5, TimeUnit.SECONDS));
                assertEquals("q", calls.poll(5, TimeUnit.SECONDS));
                // One key can already report RECOVERY_WAIT while the other
                // key's jitter draw is still pending on the cache sampler.
                var settled = new CompletableFuture<Void>();
                Runnable observeRetries = () -> {
                    for (var path : paths) {
                        if (cache.retryMetrics(path.cacheKey(), path.kind(), "").recoveryRetryAt() == null) return;
                    }
                    settled.complete(null);
                };
                var unsubscribe = cache.observeChanges(observeRetries);
                try {
                    observeRetries.run();
                    settled.get(5, TimeUnit.SECONDS);
                } finally {
                    unsubscribe.run();
                }
                // Both wait for their recovery retry: the reason is recovery_wait, not a missing candidate.
                SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.RECOVERY_WAIT
                        && view.attempts().isEmpty());
                assertTrue(calls.isEmpty());
                // Host failures are not charged, but each drew a recovery retry; the round resumes at the earliest.
                long retry = Long.MAX_VALUE;
                for (var path : paths) {
                    Long at = cache.retryMetrics(path.cacheKey(), path.kind(), "").recoveryRetryAt();
                    assertNotNull(at);
                    assertEquals(0, cache.score(path.cacheKey(), path.kind(), "").cooldownLevel());
                    retry = Math.min(retry, at);
                }
                clock.whenDueBy(retry).get(5, TimeUnit.SECONDS);
                clock.advance(Duration.ofNanos(Math.max(0, retry - clock.now())));
                assertNotNull(calls.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test void singleCandidateRecoveryRunsAtTheSampledDeadline() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain,
                () -> 1);
        var calls = new java.util.concurrent.LinkedBlockingQueue<Long>();
        var hold = new CompletableFuture<Void>();
        var first = new java.util.concurrent.atomic.AtomicBoolean(true);
        var candidate = Candidate.builder("only", CarrierKind.STREAMING, request -> {
                    calls.add(clock.now());
                    if (first.getAndSet(false)) return new CarrierOpener.Opened(List.of(), new java.io.IOException("dial failed"));
                    hold.join();
                    return new CarrierOpener.Opened(List.of());
                }).standby(true).canStart(false).layout(List.of(DUPLEX)).build();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(clock,
                SessionTestSupport.configBuilder(loops, 4)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build());
             var controller = new SessionController(SessionController.Options.builder("single-cadence", List.of(candidate)).cache(cache).clockDomain(domain).build())) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, c -> c.covered() == Directions.NONE);
            var quota = SessionTarget.Quota.builder("repair").count(1).directions(Directions.BOTH).candidates(List.of(candidate.id())).build();
            var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
            try (var control = controller.manage(fixture.client, target, ManageOptions.DEFAULT)) {
                Long at = calls.poll(5, TimeUnit.SECONDS);
                assertNotNull(at, "the initial recovery attempt reached the opener");
                long due = at + Duration.ofSeconds(1).toNanos();
                SessionTestSupport.observe(control, view -> Long.valueOf(due).equals(view.nextRetry()));
                clock.advance(Duration.ofSeconds(1).minusNanos(1));
                assertNull(calls.peek());
                clock.advance(Duration.ofNanos(1));
                assertEquals(Long.valueOf(due), calls.poll(5, TimeUnit.SECONDS));
            } finally { hold.complete(null); }
        }
    }

    @Test void aSingleCoolingStandbyCanRecoverImmediately() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var kind = CarrierKind.STREAMING;
        var called = new CompletableFuture<Long>();
        var release = new CompletableFuture<Void>();
        var candidate = Candidate.builder("only", kind, request -> {
                    called.complete(clock.now());
                    release.join();
                    return new CarrierOpener.Opened(List.of());
                }).standby(true).canStart(false).layout(List.of(DUPLEX)).build();
        cache.report(candidate.cacheKey(), kind, "", CarrierCache.Outcome.FAILED);
        var options = SessionController.Options.builder("single-recovery-cooldown", List.of(candidate)).cache(cache).clockDomain(domain).build();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                     .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build());
             var controller = new SessionController(options)) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.NONE);
            try (var control = controller.manage(fixture.client, SessionTarget.builder(0).build(), ManageOptions.DEFAULT)) {
                try {
                    assertEquals(clock.now(), called.get(5, TimeUnit.SECONDS));
                } finally {
                    control.release();
                    release.complete(null);
                }
            }
        }
    }

    @Test void enteringSuspensionShortensAnAlreadyStartedAttempt() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var entered = new CompletableFuture<OpenRequest>();
        var release = new CompletableFuture<Void>();
        var grace = Duration.ofSeconds(2);
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                     .multipath(SessionTestSupport.paths(4).resumeTimeout(grace).build()).build())) {
            CarrierOpener opener = request -> {
                entered.complete(request);
                release.join();
                return new CarrierOpener.Opened(List.of());
            };
            var candidate = Candidate.builder("attempt", CarrierKind.STREAMING, opener).canStart(false).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder("shorten-running-attempt", List.of(candidate)).clockDomain(domain).build();
            try (var controller = new SessionController(options)) {
                var session = fixture.client;
                var snapshot = session.membership().capacity();
                var timeout = options.limits().attemptTimeout();
                var request = ChangeRequest.builder(snapshot.policyRevision(), snapshot.observed(), timeout).add(List.of(candidate.member())).build();
                var admitted = Transaction.begin(session, request, controller.new Owner(), candidate, false, () -> 0, null, null);
                try (var change = admitted.change()) {
                    try {
                        var attempt = change.startControllerMember(0, opener, null, Attempt.Cause.GROWTH);
                        assertEquals(timeout, entered.get(5, TimeUnit.SECONDS).timeout());
                        session.pipes().getFirst().abort();
                        awaitCapacity(session, capacity -> capacity.covered() == Directions.NONE);
                        clock.advance(grace.minusNanos(2));
                        assertFalse(attempt.completion().isDone());
                        clock.advance(Duration.ofNanos(1));
                        assertEquals(Attempt.Disposition.DEADLINE, attempt.completion().get(5, TimeUnit.SECONDS).disposition());
                        assertFalse(session.isClosed());
                    } finally {
                        release.complete(null);
                    }
                }
            }
        }
    }

    @Test void managedDialAfterWaitsPastTheProbeWindowAndChargesARefusalAsOneFailure() throws Exception {
        String id = "scheduled";
        long initial = Duration.ofSeconds(70).toNanos();
        long updated = Duration.ofSeconds(75).toNanos();
        var retryArmed = new CompletableFuture<Void>();
        var clock = new ManualClock();
        var domain = clock.domain(at -> {
            if (at == updated) retryArmed.complete(null);
        });
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var kind = CarrierKind.STREAMING;
        var called = new CompletableFuture<Long>();
        var settled = new CompletableFuture<CarrierCache.CooldownStarted>();
        cache.report(id, kind, "", CarrierCache.Outcome.FAILED);
        cache.onCooldownEvent(event -> {
            if (event instanceof CarrierCache.CooldownStarted started) settled.complete(started);
            else settled.completeExceptionally(new AssertionError("unexpected cooldown event: " + event));
        });
        var candidate = Candidate.builder(id, kind, request -> {
                    called.complete(clock.now());
                    return new CarrierOpener.Opened(List.of(), new java.io.IOException("authenticated refusal",
                            new CarrierRetryException(Duration.ofMinutes(5))));
                }).canStart(false).layout(member(id, Directions.SEND).attachments()).build();
        var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).choice(SessionController.Choice.D160).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).cache(cache).clockDomain(domain).dialAfter(Map.of(id, initial)).build();

        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                     .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build());
             var controller = new SessionController(options)) {
            SessionTestSupport.leaveReceiveOnly(fixture);
            clock.advance(Duration.ofSeconds(5));
            try (var control = controller.manage(fixture.client, SessionTestSupport.sendRecoveryTarget(id), ManageOptions.DEFAULT)) {
                SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.DIAL_AFTER
                        && view.nextRetry() == initial);
                assertEquals(1L, cache.retryMetrics(id, kind, "").suppressions().get(SessionControl.Blocking.DIAL_AFTER));
                control.setDialAfter(id, updated);
                SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.DIAL_AFTER
                        && view.nextRetry() == updated);
                // Publication of the blocked snapshot precedes registration of the retry timer.
                retryArmed.get(5, TimeUnit.SECONDS);
                assertEquals(1L, cache.retryMetrics(id, kind, "").suppressions().get(SessionControl.Blocking.DIAL_AFTER));
                clock.advance(Duration.ofSeconds(67));

                var rescanned = control.awaitSnapshotChange(control.snapshot());
                control.setDialAfter(id, updated);
                rescanned.get(5, TimeUnit.SECONDS);
                assertEquals(1L, cache.retryMetrics(id, kind, "").suppressions().get(SessionControl.Blocking.DIAL_AFTER));
                clock.advance(Duration.ofSeconds(3).minusNanos(1));
                assertFalse(called.isDone());
                // Establish the outage before the refusal, independently of receive-side probe callbacks.
                for (var pipe : fixture.client.pipes()) pipe.abort();
                SessionTestSupport.awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.NONE);
                clock.advance(Duration.ofNanos(updated - clock.now()));
                assertEquals(updated, called.get(5, TimeUnit.SECONDS));
                // The refusal is charged to history once, but its cooldown round waits until the outage resolves.
                assertFalse(settled.isDone());
                // The cooldown is published before the attempt gives up its per-key reservation.
                var afterRelease = new CompletableFuture<CarrierCache.Suppression>();
                Runnable observeRelease = () -> {
                    var admission = cache.admission(id, kind, "", false);
                    if (admission != CarrierCache.Suppression.ALREADY_IN_FLIGHT) afterRelease.complete(admission);
                };
                var unsubscribe = cache.observeChanges(observeRelease);
                try {
                    observeRelease.run();
                    assertEquals(CarrierCache.Suppression.PEER_RETRY, afterRelease.get(5, TimeUnit.SECONDS));
                } finally {
                    unsubscribe.run();
                }
                var score = cache.score(id, kind, "");
                assertEquals(2, score.attempts());
                assertEquals(1, score.cooldownLevel());
                assertFalse(settled.isDone());
            }
        }
    }

    private static MemberSpec member(String name, Directions direction) {
        return new MemberSpec(name, List.of(new AttachmentSpec(direction, PipeOptions.defaults())));
    }

    @Test void runtimeStabilityHoldStillRequiresRoundTrip() throws Exception {
        var domain = new ManualClock().domain();
        var policy = SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(3));
        assertEquals(Duration.ofSeconds(5), policy.stabilityHold());
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 3)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .multipath(SessionTestSupport.paths(3).stabilityHold(policy.stabilityHold()).build()).build())) {
            var session = fixture.client;
            session.membership().setSessionPolicy(policy.withRevision(1).withStabilityHold(Duration.ZERO));
            io.zmux.control.Ports.ACCESS.run(session, op -> {
                io.zmux.control.Ports.ACCESS.driver(session).core().revalidatePipes(0, false);
                assertFalse(io.zmux.control.Ports.ACCESS.driver(session).core().pipeHealth(0).send().settled());
                return null;
            });
            SessionTestSupport.await(session, () -> session.pipes().getFirst().health().orElseThrow().send().settled());
        }
    }

    @Test void replacementBatchObeysHeadroom() throws Exception {
        assertReplacementBatch(1, 2, 1, 4);
        assertReplacementBatch(2, 2, 2, 4);
        assertReplacementBatch(2, 1, 1, 4);
        assertReplacementBatch(2, 0, 0, 4);
        assertReplacementBatch(3, 3, 2, 4);
        assertReplacementBatch(3, 1, 1, 4);
    }

    /** A free steady slot admits a replacement without join headroom: controller and admission share one room rule. */
    @Test void replacementUsesAFreeSteadySlot() throws Exception {
        assertReplacementBatch(3, 0, 1, 5);
    }

    private static void assertReplacementBatch(int batch, int headroom, int expected, int steady) throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var limits = CapacityLimits.defaults().withSteadyAttachments(steady).withJoinHeadroom(headroom);
        SessionController owner;
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, steady)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .multipath(SessionTestSupport.paths(steady).steadyAttachments(limits.steadyAttachments())
                                // The clock stands still, so the first batch never settles and no second one follows.
                                .stabilityHold(Duration.ofSeconds(1))
                                .joinHeadroom(limits.joinHeadroom()).localCarriers(limits.localCarriers())
                                .pendingPeerJoins(limits.pendingPeerJoins()).build()).build())) {
            var candidate = Candidate.builder("extra", CarrierKind.STREAMING, request -> {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    }).canStart(false).layout(List.of(DUPLEX)).build();
            var quota = SessionTarget.Quota.builder("service").count(3).candidates(List.of("extra")).build();
            var group = batch == 1 ? new SessionTarget.Group("pool", List.of(quota), SessionTarget.Rotation.NONE, 1)
                    : new SessionTarget.Group("pool", List.of(quota), SessionTarget.Rotation.NONE, batch);
            var options = SessionController.Options.builder("batch-headroom", List.of(candidate)).clockDomain(domain).build();
            owner = new SessionController(options);
            try (owner; var control = owner.manage(fixture.client, SessionTarget.builder(1).groups(List.of(group)).build(), ManageOptions.DEFAULT)) {
                var current = control.snapshot();
                while (current.blocked() != SessionControl.Blocking.NONE || !current.attempts().isEmpty()
                        || current.capacity().localAttachments() != 4) {
                    current = control.awaitSnapshotChange(current).get(5, TimeUnit.SECONDS);
                }
                var old = new java.util.LinkedHashSet<MemberId>();
                current.capacity().members().stream().filter(member -> member.candidate().equals("extra"))
                        .forEach(member -> old.add(member.id()));
                control.setTarget(SessionTarget.builder(2).groups(List.of(group)).replace(List.of(new SessionTarget.Replacement("move", old, 0, List.of()))).build());
                var block = expected == 0 ? SessionControl.Blocking.NO_JOIN_CAPACITY : SessionControl.Blocking.STABILITY;
                while (current.targetRevision() != 2 || current.blocked() != block) {
                    current = control.awaitSnapshotChange(current).get(5, TimeUnit.SECONDS);
                }
                assertEquals(4 + expected, current.capacity().localAttachments());
            }
        }
        // The next case reuses the domain name.
        owner.done().get(5, TimeUnit.SECONDS);
    }

    @Test void reconcilesARegisteredQuotaAndDrainsOnlyItsMembers() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 3))) {
            var opened = new CompletableFuture<OpenRequest>();
            var candidate = Candidate.builder("extra", CarrierKind.QUIC, request -> {
                        var io = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(io[1], JoinHint.inBand(null));
                        opened.complete(request);
                        return new CarrierOpener.Opened(List.of(io[0]));
                    }).cacheKey("route").canStart(false).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45))).build();
            try (var controller = new SessionController(options);
                 var control = controller.manage(fixture.client, target(1, 1), ManageOptions.DEFAULT)) {
                assertEquals(CarrierOpener.Stage.JOIN, opened.get(30, TimeUnit.SECONDS).stage());
                var added = awaitCapacity(fixture.client, snapshot -> snapshot.members().stream()
                        .anyMatch(member -> member.candidate().equals("extra") && member.covered() == Directions.BOTH));
                assertEquals(2, added.localAttachments());

                var current = control.snapshot();
                while (current.blocked() != SessionControl.Blocking.NONE || !current.attempts().isEmpty()
                        || current.capacity().localAttachments() != 2) {
                    current = control.awaitSnapshotChange(current).get(30, TimeUnit.SECONDS);
                }
                try (var cleanup = controller.new Owner().acquire(null, false, options.limits().maximumCleanupAttachments(), false, () -> 0, Long.MAX_VALUE).lease()) {
                    assertNotNull(cleanup);
                    var empty = target(2, 0);
                    control.setTarget(empty);
                    control.setTarget(empty);
                    assertThrows(IllegalArgumentException.class, () -> control.setTarget(target(1, 0)));
                    current = control.snapshot();
                    while (current.targetRevision() != 2 || current.blocked() != SessionControl.Blocking.BLOCKED_CLEANUP) {
                        current = control.awaitSnapshotChange(current).get(30, TimeUnit.SECONDS);
                    }
                    assertTrue(current.capacity().members().stream().anyMatch(member -> member.candidate().equals("extra")
                            && member.covered() == Directions.BOTH && !member.draining()));
                }
                var drained = awaitCapacity(fixture.client, snapshot -> snapshot.members().stream()
                        .noneMatch(member -> member.candidate().equals("extra") && member.covered() != Directions.NONE));
                assertEquals(Directions.BOTH, drained.covered());
                assertEquals(1, drained.members().stream().filter(m -> m.candidate().isEmpty()).count());
                var committed = SessionTestSupport.awaitEvent(SessionEvent.DrainCommitted.class,
                        () -> fixture.client.nextEvent(Duration.ofSeconds(5)));
                assertEquals(control.generation(), committed.generation());
                assertEquals(2, committed.revision());
                assertEquals(Set.of(added.members().stream().filter(m -> m.candidate().equals("extra")).findFirst().orElseThrow().id()),
                        committed.draining());
                control.release();
                control.done().get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Test void replacementWaitsForAvoidanceExpiryAndSettlesOnceTheOldMemberRetires() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var opens = new java.util.concurrent.atomic.AtomicInteger();
        var settle = Duration.ofSeconds(5);
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3)
                     .multipath(SessionTestSupport.paths(3).stabilityHold(settle).build())
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()).build())) {
            var fixtureOpener = SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io);
            var candidate = Candidate.builder("extra", CarrierKind.STREAMING, request -> {
                        opens.incrementAndGet();
                        return fixtureOpener.open(request);
                    }).canStart(false).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).clockDomain(domain).build();
            try (var controller = new SessionController(options);
                 var control = controller.manage(fixture.client, target(1, 1), ManageOptions.DEFAULT)) {
                var initial = SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.NONE
                        && view.capacity().members().stream().anyMatch(m -> m.candidate().equals("extra") && m.complete()));
                var member = initial.capacity().members().stream().filter(m -> m.candidate().equals("extra")).findFirst().orElseThrow().id();
                var duration = Duration.ofSeconds(1);
                long expires = clock.now() + duration.toNanos();
                var intent = new SessionTarget.Replacement("rotation", Set.of(member), 0, List.of(),
                        List.of(new SessionTarget.CandidateAvoidance("extra", java.util.OptionalLong.of(expires))));
                control.setTarget(SessionTarget.builder(2).groups(target(2, 1).groups()).replace(List.of(intent)).build());
                var blocked = SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.CANDIDATE_AVOIDED);
                assertEquals(expires, blocked.nextRetry());
                assertEquals(List.of(new SessionControl.ReplacementState("rotation", member,
                        SessionControl.ReplacementOutcome.PENDING, SessionControl.ReplacementReason.PRESENT)), blocked.replacements());
                assertEquals(1, opens.get());
                clock.whenDueBy(expires).get(5, TimeUnit.SECONDS);
                clock.advanceInSteps(duration, () -> SessionTestSupport.quiesce(fixture, clock));
                var settling = SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.STABILITY);
                control.setTarget(SessionTarget.builder(3).groups(target(3, 1).groups()).replace(List.of(intent)).build());
                var renewed = SessionTestSupport.observe(control, view -> view.targetRevision() == 3
                        && view.blocked() == SessionControl.Blocking.STABILITY);
                assertEquals(settling.attempts(), renewed.attempts());
                assertEquals(2, opens.get());
                clock.advanceInSteps(settle, () -> SessionTestSupport.quiesce(fixture, clock));
                var done = SessionTestSupport.observe(control, view -> view.replacements().stream()
                        .anyMatch(r -> r.state() == SessionControl.ReplacementOutcome.DONE));
                assertEquals(List.of(new SessionControl.ReplacementState("rotation", member,
                        SessionControl.ReplacementOutcome.DONE, SessionControl.ReplacementReason.RETIRED)), done.replacements());
                assertEquals(Directions.BOTH, done.capacity().covered());
                assertEquals(2, opens.get());
            }
        }
    }

    private static SessionTarget target(long revision, int members) {
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("group",
                List.of(SessionTarget.Quota.builder("quota").count(members).directions(Directions.BOTH).candidates(List.of("extra")).build()), SessionTarget.Rotation.NONE, 1))).build();
    }

}
