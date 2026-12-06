package io.zmux;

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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).build());
             var controller = new SessionController(SessionController.Options.of("quality-input", List.of()).withClockDomain(domain));
             var control = controller.manage(fixture.client, SessionTarget.empty())) {
            var cap = fixture.client.capacity();
            var member = cap.members().getFirst();
            var path = member.paths().getFirst();
            long generation = path.health().send().evidenceGeneration();
            var bad = new SessionTarget.QualityInput(control.snapshot().generation(), 0, member.id(), path.pipe(),
                    Direction.OUTBOUND, generation + 1, SessionTarget.QualityInput.Field.HEALTH, 0, 0, 0, null, 0);
            var replace = new SessionTarget.Replacement("quality", Set.of(member.id()), 0, List.of(bad));
            assertThrows(SessionController.StaleDecisionException.class,
                    () -> control.setTarget(new SessionTarget(1, List.of(), List.of(replace))));
            assertEquals(0, control.snapshot().targetRevision());

        }
    }

    @Test void releaseAndTakeoverCompareTheExactHandle() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4));
             var first = new SessionController(SessionController.Options.of("handoff-a", List.of()));
             var second = new SessionController(SessionController.Options.of("handoff-b", List.of()))) {
            var target = SessionTarget.empty();
            var original = first.manage(fixture.client, target);
            assertThrows(IllegalArgumentException.class, () -> first.takeOver(original, target));
            var next = second.takeOver(original, target);
            assertEquals(original.generation(), next.snapshot().predecessor());
            assertEquals(original.generation() + 1, next.generation());
            assertThrows(SessionController.StaleBindingException.class, original::release);
            assertThrows(SessionController.StaleBindingException.class, () -> first.takeOver(original, target));
            next.release();
            var again = first.manage(fixture.client, target);
            assertEquals(next.generation() + 1, again.generation());
            assertNull(again.snapshot().predecessor());
            again.release();
        }
    }

    @Test void stableMemberRegistrationAndSubsequentSharedFaultRearmHealthReset() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var defaults = CarrierCache.Config.DEFAULT;
        var cache = new CarrierCache(defaults.withHealthReset(Duration.ofMillis(10)), domain);
        String key = "stable";
        var kind = CarrierKind.STREAMING;
        var candidate = new SessionController.Candidate(key, key, kind, "", 0, false, false, List.of(DUPLEX),
                (setup, request) -> { throw new AssertionError("unexpected opener"); });
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).noMaxIdleTimeout().build());
             var controller = new SessionController(SessionController.Options.of("health-reset", List.of(candidate)).withCache(cache).withClockDomain(domain))) {
            var feedback = new MemberFeedback(controller, fixture.client);
            var id = new MemberId(17);
            cache.report(key, kind, "", CarrierCache.Outcome.FAILED);
            fixture.client.run(op -> {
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
            fixture.client.run(op -> {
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
        var one = new SessionController.Candidate("one", "old-one", kind, "", 0, false, false, List.of(DUPLEX),
                (setup, request) -> { throw new AssertionError("unexpected opener"); });
        var two = new SessionController.Candidate("two", "old-two", kind, "", 0, false, false, List.of(DUPLEX),
                (setup, request) -> { throw new AssertionError("unexpected opener"); });
        try (var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(one, two)))) {
            assertThrows(NoEligibleCandidateException.class, () -> controller.rekeyCandidates(Map.of("one", "new-one", "missing", "x")));
            assertThrows(IllegalArgumentException.class, () -> controller.rekeyCandidates(Map.of("one", "new-one", "two", "")));
            assertEquals("old-one", controller.candidate("one").cacheKey());
            assertEquals("old-two", controller.candidate("two").cacheKey());
            controller.rekeyCandidates(Map.of("one", "new-one"));
            assertEquals("new-one", controller.candidate("one").cacheKey());
            assertEquals("old-two", controller.candidate("two").cacheKey());
            assertEquals(List.of("one", "two"), controller.candidates().stream().map(SessionController.Candidate::id).toList());
        }
    }

    /** A live member keeps the key it was attributed under: its feedback is charged there after a rekey. */
    @Test void rekeyedMemberFeedbackStaysOnItsOwnKey() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var kind = CarrierKind.STREAMING;
        var candidate = new SessionController.Candidate("route", "old", kind, "", 0, false, false, List.of(DUPLEX),
                (setup, request) -> { throw new AssertionError("unexpected opener"); });
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).noMaxIdleTimeout().build());
             var controller = new SessionController(SessionController.Options.of("rekey-feedback", List.of(candidate)).withCache(cache).withClockDomain(domain))) {
            var feedback = new MemberFeedback(controller, fixture.client);
            var id = new MemberId(17);
            fixture.client.run(op -> {
                feedback.observe(new io.zmux.internal.core.SessionCapacity.MemberHealth(id, "route", Directions.BOTH,
                        Directions.BOTH, Directions.BOTH, domain.now(), false, false, null));
                return null;
            });
            controller.rekeyCandidates(Map.of("route", "new"));
            clock.advance(Duration.ofMillis(1));
            fixture.client.run(op -> {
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
                var initial = session.capacity().members().getFirst();
                CarrierOpener unused = (setup, request) -> { throw new AssertionError("unexpected carrier open"); };
                var primary = new SessionController.Candidate("primary", "primary", CarrierKind.STREAMING, "original",
                        0, false, false, List.of(DUPLEX), unused);
                var other = new SessionController.Candidate("other", "other", CarrierKind.STREAMING, "original",
                        0, false, false, List.of(DUPLEX), unused);
                try (var first = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(primary)).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)));
                     var second = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(primary, other)).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)))) {
                    var target = SessionTarget.empty();
                    try (var control = first.manage(session, target)) {
                        assertThrows(IllegalStateException.class, () -> second.manage(session, target, primary.id()));
                        assertEquals("", session.capacity().members().getFirst().candidate());
                        control.release();
                        control.done().get(30, TimeUnit.SECONDS);
                    }
                    try (var control = first.manage(session, target, primary.id())) {
                        assertEquals(primary.id(), control.snapshot().capacity().members().getFirst().candidate());
                        control.release();
                        control.done().get(30, TimeUnit.SECONDS);
                    }
                    assertThrows(IllegalArgumentException.class, () -> second.manage(session, target, other.id()));
                    try (var control = second.manage(session, target, primary.id())) {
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
            var config = ZmuxConfig.builder().eventLoops(loops).build();
            try (var listener = Zmux.listener(ListenerConfig.of(config))) {
                var firstEntered = new CompletableFuture<Void>();
                var releaseFirst = new CompletableFuture<Void>();
                var rejected = new DiscardProbe();
                var first = new SessionController.Candidate("first", "first", CarrierKind.STREAMING, "", 0, false, true,
                        List.of(DUPLEX), (setup, request) -> {
                            firstEntered.complete(null);
                            releaseFirst.join();
                            return new CarrierOpener.Opened(List.of(rejected.carrier()));
                        });
                var backup = new SessionController.Candidate("backup", "backup", CarrierKind.STREAMING, "", 1, false, true,
                        List.of(DUPLEX), (setup, request) -> {
                            firstEntered.join();
                            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                            listener.adapter().handle(pair[1], JoinHint.inBand(null));
                            return new CarrierOpener.Opened(List.of(pair[0]));
                        });
                var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(first, backup)).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45)));
                var controller = new SessionController(options);
                try {
                    try (var session = controller.open(config, SessionTarget.empty()).session();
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
            var config = ZmuxConfig.builder().eventLoops(loops).sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(3)))
                    .pipeAuth(PipeAuth.psk(new byte[32]).withEndToEnd()).resumeTimeout(Duration.ofMinutes(2)).build();
            try (var fixture = new SessionTestSupport.Fixture(config)) {
                var session = fixture.client;
                var receive = new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults());
                var before = session.capacity();
                var request = new ChangeRequest(before.policyRevision(), before.observed(), Duration.ofMinutes(1),
                        List.of(new MemberSpec("old", List.of(receive))), Set.of(), 0);
                MemberId original;
                try (var addition = session.beginChange(request)) {
                    var attempt = addition.startMember(0, (setup, open) -> {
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
                var old = new SessionController.Candidate("old", "old", CarrierKind.STREAMING, "", 0, false, false,
                        List.of(receive), (setup, open) -> { throw new AssertionError("old member is already present"); });
                var replacement = new SessionController.Candidate("extra", "extra", CarrierKind.QUIC, "", 0, false, false,
                        List.of(DUPLEX), (setup, open) -> {
                            if (openers.incrementAndGet() == 1) {
                                var registration = setup.onCancel(() -> cancelled.complete(null));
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
                        });
                var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(old, replacement)).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(1).withAttemptTimeout(Duration.ofMinutes(1)));
                var desired = new SessionTarget(1, target(1, 1).groups(), List.of(new SessionTarget.Replacement("replace", Set.of(original), 0, List.of())));
                var controller = new SessionController(options);
                try (controller) {
                    try (var control = controller.manage(session, desired)) {
                        try {
                            entered.get(30, TimeUnit.SECONDS);
                            control.setTarget(new SessionTarget(2, List.of(new SessionTarget.Group("group",
                                    List.of(SessionTarget.Quota.builder("quota").count(1).directions(Directions.RECEIVE).candidates(List.of("old")).build()), SessionTarget.Rotation.NONE)), List.of()));
                            cancelled.get(30, TimeUnit.SECONDS);
                        } finally {
                            returnCarrier.complete(null);
                        }
                        // Quotas govern planned changes. Recovery can still use extra for the missing send direction.
                        recoveryEntered.get(30, TimeUnit.SECONDS);
                        discarded.await();
                        var current = session.capacity();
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
            var config = ZmuxConfig.builder().eventLoops(loops).sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(2)))
                    .pipeAuth(PipeAuth.psk(new byte[32]).withEndToEnd()).noMaxIdleTimeout()
                    .liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build();
            try (var fixture = new SessionTestSupport.Fixture(config)) {
                var session = fixture.client;
                var capacity = session.capacity();
                var request = new ChangeRequest(capacity.policyRevision(), capacity.observed(), Duration.ofMinutes(1),
                        List.of(new MemberSpec("late", List.of(DUPLEX))), Set.of(), 0);
                var discarded = new DiscardProbe();
                var entered = new CompletableFuture<Void>();
                var proceed = new CompletableFuture<Void>();
                try (var change = session.beginChange(request)) {
                    var attempt = change.startMember(0, (setup, open) -> {
                        entered.complete(null);
                        proceed.join();
                        return new CarrierOpener.Opened(List.of(discarded.carrier()));
                    });
                    try {
                        entered.get(30, TimeUnit.SECONDS);
                        session.driver.loop().advanceTimersForTests(request.timeout().toNanos()).get(30, TimeUnit.SECONDS);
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
                SessionTestSupport.configBuilder(loops, 4).resumeTimeout(Duration.ofMinutes(2)).build())) {
            var confirmWinner = new CompletableFuture<Void>();
            var alternateEntered = new CompletableFuture<Void>();
            var alternateCancelled = new CompletableFuture<Void>();
            var returnAlternates = new CompletableFuture<Void>();
            var first = new SessionController.Candidate("winner", "winner", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(DUPLEX), (setup, request) -> {
                        confirmWinner.join();
                        return SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io).open(setup, request);
                    });
            var alternate = new SessionController.Candidate("alternate", "alternate", CarrierKind.STREAMING, "", 1, false, false,
                    List.of(DUPLEX), (setup, request) -> {
                        var registration = setup.onCancel(() -> alternateCancelled.complete(null));
                        try {
                            alternateEntered.complete(null);
                            returnAlternates.join();
                            return new CarrierOpener.Opened(List.of());
                        } finally {
                            registration.close();
                        }
                    });
            var quota = SessionTarget.Quota.builder("recovery").count(1).directions(Directions.BOTH).candidates(List.of(first.id(), alternate.id())).build();
            var target = new SessionTarget(1, List.of(new SessionTarget.Group("recovery", List.of(quota), SessionTarget.Rotation.NONE)), List.of());
            var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(first, alternate));
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.NONE);
            try (var controller = new SessionController(options); var control = controller.manage(fixture.client, target)) {
                try {
                    alternateEntered.get(5, TimeUnit.SECONDS);
                    confirmWinner.complete(null);
                    alternateCancelled.get(5, TimeUnit.SECONDS);
                    assertEquals(Directions.BOTH, fixture.client.capacity().covered());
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
                SessionTestSupport.configBuilder(loops, 4).resumeTimeout(Duration.ofMinutes(2)).build())) {
            var session = fixture.client;
            SessionTestSupport.leaveReceiveOnly(fixture);
            var returned = new CompletableFuture<Void>();
            var entered = new CompletableFuture<CarrierOpener.Request>();
            var carrier = new DiscardProbe();
            try (var recovery = SessionTestSupport.change(session, member("recovery", Directions.SEND), Set.of())) {
                var attempt = recovery.startControllerMember(0, (scope, request) -> {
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
        var entered = new CompletableFuture<CarrierOpener.Request>();
        var release = new CompletableFuture<Void>();
        var candidate = new SessionController.Candidate(key, key, CarrierKind.STREAMING, "", 0, false, false,
                member(key, Directions.SEND).attachments(), (scope, request) -> {
                    entered.complete(request);
                    release.join();
                    return new CarrierOpener.Opened(List.of(), new java.io.IOException("fixture stopped"));
                });
        var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidate)).withChoice(SessionController.Choice.D160).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).withCache(cache);
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, limits.steadyAttachments())
                     .resumeTimeout(Duration.ofMinutes(2)).sessionPolicy(denied).build());
             var controller = new SessionController(options)) {
            SessionTestSupport.leaveReceiveOnly(fixture);
            try (var control = controller.manage(fixture.client, SessionTestSupport.sendRecoveryTarget(key))) {
                var blocked = SessionTestSupport.observe(control, view -> view.blocked() != SessionControl.Blocking.NONE);
                assertEquals(SessionControl.Blocking.UNAUTHORIZED, blocked.blocked());
                assertEquals(0, blocked.capacity().reserved());
                assertTrue(blocked.attempts().isEmpty());
                assertFalse(entered.isDone());
                var score = cache.score(key, candidate.kind(), candidate.variant());
                assertEquals(0, score.attempts());
                assertTrue(score.cooling().isEmpty());

                fixture.client.setSessionPolicy(denied.withRevision(2).withTopology(Map.of(key, Directions.SEND)));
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

    static ClockDomain domain(SpliceHooksTest.ManualClock clock) {
        return domain(clock, ignored -> {});
    }

    static ClockDomain domain(SpliceHooksTest.ManualClock clock, java.util.function.LongConsumer scheduled) {
        return clock.domain(scheduled);
    }

    /**
     * One recovery opportunity counts only the blocked candidates ranked before the one it starts: x (tier 0, held by
     * the host's dial-after) counts, z (tier 2, the same) ranked after the started y does not.
     */
    @Test void aRecoveryCountsOnlyTheBlockedCandidatesRankedBeforeItsStart() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var started = new java.util.concurrent.CompletableFuture<Void>();
        var release = new java.util.concurrent.CompletableFuture<Void>();
        var layout = List.of(DUPLEX);
        CarrierOpener blockedOpener = (setup, request) -> { throw new AssertionError("a blocked candidate opened"); };
        var x = new SessionController.Candidate("x", "x", CarrierKind.STREAMING, "", 0, false, false, layout, blockedOpener);
        var y = new SessionController.Candidate("y", "y", CarrierKind.STREAMING, "", 1, false, false, layout, (setup, request) -> {
            started.complete(null);
            release.join();
            return new CarrierOpener.Opened(List.of());
        });
        var z = new SessionController.Candidate("z", "z", CarrierKind.STREAMING, "", 2, false, false, layout, blockedOpener);
        var quota = SessionTarget.Quota.builder("both").count(1).directions(Directions.BOTH).candidates(List.of("x", "y", "z")).build();
        var group = new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE);
        long later = clock.now() + Duration.ofHours(1).toNanos();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).resumeTimeout(Duration.ofMinutes(2)).build());
             var controller = new SessionController(SessionController.Options.of("ranked-suppression", List.of(x, y, z))
                     .withCache(cache).withClockDomain(domain).withDialAfter(Map.of("x", later, "z", later)))) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, c -> c.covered() == Directions.NONE);
            try (var control = controller.manage(fixture.client, new SessionTarget(1, List.of(group), List.of()))) {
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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var calls = new java.util.concurrent.LinkedBlockingQueue<String>();
        var layout = List.of(DUPLEX);
        var paths = new java.util.ArrayList<SessionController.Candidate>();
        for (String key : List.of("p", "q")) {
            paths.add(new SessionController.Candidate(key, key, CarrierKind.STREAMING, "", 0, false, false, layout,
                    (setup, request) -> { calls.add(key); throw new IllegalStateException("host callback"); }));
        }
        var quota = SessionTarget.Quota.builder("both").count(1).directions(Directions.BOTH).candidates(List.of("p", "q")).build();
        var group = new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).resumeTimeout(Duration.ofMinutes(2)).build());
             var controller = new SessionController(SessionController.Options.of("neutral-round", paths).withCache(cache).withClockDomain(domain))) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, c -> c.covered() == Directions.NONE);
            try (var control = controller.manage(fixture.client, new SessionTarget(1, List.of(group), List.of()))) {
                assertEquals("p", calls.poll(5, TimeUnit.SECONDS));
                assertEquals("q", calls.poll(5, TimeUnit.SECONDS));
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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain,
                new java.util.Random(0) { @Override public double nextDouble() { return 1; } });
        var calls = new java.util.concurrent.LinkedBlockingQueue<Long>();
        var hold = new CompletableFuture<Void>();
        var first = new java.util.concurrent.atomic.AtomicBoolean(true);
        var candidate = new SessionController.Candidate("only", "only", CarrierKind.STREAMING, "", 0, true, false,
                List.of(DUPLEX), (setup, request) -> {
                    calls.add(clock.now());
                    if (first.getAndSet(false)) return new CarrierOpener.Opened(List.of(), new java.io.IOException("dial failed"));
                    hold.join();
                    return new CarrierOpener.Opened(List.of());
                });
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).resumeTimeout(Duration.ofMinutes(2)).build());
             var controller = new SessionController(SessionController.Options.of("single-cadence", List.of(candidate)).withCache(cache).withClockDomain(domain))) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, c -> c.covered() == Directions.NONE);
            var quota = SessionTarget.Quota.builder("repair").count(1).directions(Directions.BOTH).candidates(List.of(candidate.id())).build();
            var target = new SessionTarget(1, List.of(new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE)), List.of());
            try (var control = controller.manage(fixture.client, target)) {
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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var kind = CarrierKind.STREAMING;
        var called = new CompletableFuture<Long>();
        var release = new CompletableFuture<Void>();
        var candidate = new SessionController.Candidate("only", "only", kind, "", 0, true, false,
                List.of(DUPLEX), (setup, request) -> {
                    called.complete(clock.now());
                    release.join();
                    return new CarrierOpener.Opened(List.of());
                });
        cache.report(candidate.cacheKey(), kind, "", CarrierCache.Outcome.FAILED);
        var options = SessionController.Options.of("single-recovery-cooldown", List.of(candidate)).withCache(cache).withClockDomain(domain);
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .clockDomain(domain).resumeTimeout(Duration.ofMinutes(2)).build());
             var controller = new SessionController(options)) {
            fixture.client.pipes().getFirst().abort();
            awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.NONE);
            try (var control = controller.manage(fixture.client, SessionTarget.empty())) {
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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var entered = new CompletableFuture<CarrierOpener.Request>();
        var release = new CompletableFuture<Void>();
        var grace = Duration.ofSeconds(2);
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .clockDomain(domain).resumeTimeout(grace).build())) {
            CarrierOpener opener = (setup, request) -> {
                entered.complete(request);
                release.join();
                return new CarrierOpener.Opened(List.of());
            };
            var candidate = new SessionController.Candidate("attempt", "attempt", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(DUPLEX), opener);
            var options = SessionController.Options.of("shorten-running-attempt", List.of(candidate)).withClockDomain(domain);
            try (var controller = new SessionController(options)) {
                var session = fixture.client;
                var snapshot = session.capacity();
                var timeout = options.limits().attemptTimeout();
                var request = new ChangeRequest(snapshot.policyRevision(), snapshot.observed(), timeout,
                        List.of(candidate.member()), Set.of(), 0);
                var admitted = CapacityChange.begin(session, request, controller.new Owner(), candidate, false, () -> 0, null, null);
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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock, at -> {
            if (at == updated) retryArmed.complete(null);
        });
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var kind = CarrierKind.STREAMING;
        var called = new CompletableFuture<Long>();
        var settled = new CompletableFuture<CarrierCache.CooldownStarted>();
        var subscribed = new CompletableFuture<Void>();
        cache.report(id, kind, "", CarrierCache.Outcome.FAILED);
        cache.cooldownEvents().subscribe(new java.util.concurrent.Flow.Subscriber<>() {
            @Override public void onSubscribe(java.util.concurrent.Flow.Subscription subscription) {
                subscription.request(1);
                subscribed.complete(null);
            }
            @Override public void onNext(CarrierCache.CooldownEvent event) {
                if (event instanceof CarrierCache.CooldownStarted started) settled.complete(started);
                else settled.completeExceptionally(new AssertionError("unexpected cooldown event: " + event));
            }
            @Override public void onError(Throwable failure) { settled.completeExceptionally(failure); }
            @Override public void onComplete() { }
        });
        subscribed.get(5, TimeUnit.SECONDS);
        var candidate = new SessionController.Candidate(id, id, kind, "", 0, false, false,
                member(id, Directions.SEND).attachments(), (setup, request) -> {
                    called.complete(clock.now());
                    return new CarrierOpener.Opened(List.of(), new java.io.IOException("authenticated refusal",
                            new CarrierRetryException(Duration.ofMinutes(5))));
                });
        var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidate)).withChoice(SessionController.Choice.D160).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).withCache(cache).withClockDomain(domain).withDialAfter(Map.of(id, initial));

        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .clockDomain(domain).resumeTimeout(Duration.ofMinutes(2)).build());
             var controller = new SessionController(options)) {
            SessionTestSupport.leaveReceiveOnly(fixture);
            clock.advance(Duration.ofSeconds(5));
            try (var control = controller.manage(fixture.client, SessionTestSupport.sendRecoveryTarget(id))) {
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
        var domain = domain(new SpliceHooksTest.ManualClock());
        var policy = SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(3));
        assertEquals(Duration.ofSeconds(5), policy.stabilityHold());
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 3).clockDomain(domain).sessionPolicy(policy).build())) {
            var session = fixture.client;
            session.setSessionPolicy(policy.withRevision(1).withStabilityHold(Duration.ZERO));
            session.run(op -> {
                session.core.revalidatePipes(0, false);
                assertFalse(session.core.pipeHealth(0).send().settled());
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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var limits = CapacityLimits.defaults().withSteadyAttachments(steady).withJoinHeadroom(headroom);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, steady).clockDomain(domain)
                        .sessionPolicy(SessionPolicy.defaults().withLimits(limits)).build())) {
            var candidate = new SessionController.Candidate("extra", "extra", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(DUPLEX), (setup, request) -> {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    });
            var quota = SessionTarget.Quota.builder("service").count(3).candidates("extra").build();
            var group = batch == 1 ? new SessionTarget.Group("pool", List.of(quota), SessionTarget.Rotation.NONE)
                    : new SessionTarget.Group("pool", List.of(quota), SessionTarget.Rotation.NONE, batch);
            var options = SessionController.Options.of("batch-headroom", List.of(candidate)).withClockDomain(domain);
            try (var controller = new SessionController(options);
                 var control = controller.manage(fixture.client, new SessionTarget(1, List.of(group), List.of()))) {
                var current = control.snapshot();
                while (current.blocked() != SessionControl.Blocking.NONE || !current.attempts().isEmpty()
                        || current.capacity().localAttachments() != 4) {
                    current = control.awaitSnapshotChange(current).get(5, TimeUnit.SECONDS);
                }
                var old = new java.util.LinkedHashSet<MemberId>();
                current.capacity().members().stream().filter(member -> member.candidate().equals("extra"))
                        .forEach(member -> old.add(member.id()));
                control.setTarget(new SessionTarget(2, List.of(group),
                        List.of(new SessionTarget.Replacement("move", old, 0, List.of()))));
                var block = expected == 0 ? SessionControl.Blocking.NO_JOIN_CAPACITY : SessionControl.Blocking.STABILITY;
                while (current.targetRevision() != 2 || current.blocked() != block) {
                    current = control.awaitSnapshotChange(current).get(5, TimeUnit.SECONDS);
                }
                assertEquals(4 + expected, current.capacity().localAttachments());
            }
        }
    }

    @Test void reconcilesARegisteredQuotaAndDrainsOnlyItsMembers() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 3))) {
            var opened = new CompletableFuture<CarrierOpener.Request>();
            var candidate = new SessionController.Candidate("extra", "route", CarrierKind.QUIC, "", 0, false, false,
                    List.of(DUPLEX), (setup, request) -> {
                        var io = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(io[1], JoinHint.inBand(null));
                        opened.complete(request);
                        return new CarrierOpener.Opened(List.of(io[0]));
                    });
            var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidate)).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45)));
            try (var controller = new SessionController(options);
                 var control = controller.manage(fixture.client, target(1, 1))) {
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
        var clock = new SpliceHooksTest.ManualClock();
        var domain = domain(clock);
        var opens = new java.util.concurrent.atomic.AtomicInteger();
        var settle = Duration.ofSeconds(5);
        var policy = SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(3)).withStabilityHold(settle);
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3)
                     .sessionPolicy(policy).clockDomain(domain).build())) {
            var fixtureOpener = SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io);
            var candidate = new SessionController.Candidate("extra", "extra", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(DUPLEX), (setup, request) -> {
                        opens.incrementAndGet();
                        return fixtureOpener.open(setup, request);
                    });
            var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidate)).withClockDomain(domain);
            try (var controller = new SessionController(options);
                 var control = controller.manage(fixture.client, target(1, 1))) {
                var initial = SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.NONE
                        && view.capacity().members().stream().anyMatch(m -> m.candidate().equals("extra") && m.complete()));
                var member = initial.capacity().members().stream().filter(m -> m.candidate().equals("extra")).findFirst().orElseThrow().id();
                var duration = Duration.ofSeconds(1);
                long expires = clock.now() + duration.toNanos();
                var intent = new SessionTarget.Replacement("rotation", Set.of(member), 0, List.of(),
                        List.of(new SessionTarget.CandidateAvoidance("extra", java.util.OptionalLong.of(expires))));
                control.setTarget(new SessionTarget(2, target(2, 1).groups(), List.of(intent)));
                var blocked = SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.CANDIDATE_AVOIDED);
                assertEquals(expires, blocked.nextRetry());
                assertEquals(List.of(new SessionControl.ReplacementState("rotation", member,
                        SessionControl.ReplacementOutcome.PENDING, SessionControl.ReplacementReason.PRESENT)), blocked.replacements());
                assertEquals(1, opens.get());
                clock.whenDueBy(expires).get(5, TimeUnit.SECONDS);
                clock.advanceInSteps(duration, () -> SessionTestSupport.quiesce(fixture, clock));
                var settling = SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.STABILITY);
                control.setTarget(new SessionTarget(3, target(3, 1).groups(), List.of(intent)));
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
        return new SessionTarget(revision, List.of(new SessionTarget.Group("group",
                List.of(SessionTarget.Quota.builder("quota").count(members).directions(Directions.BOTH).candidates(List.of("extra")).build()), SessionTarget.Rotation.NONE)), List.of());
    }

}
