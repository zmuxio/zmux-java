package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CapacityChange;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ClockDomain;
import io.zmux.Direction;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.Hooks;
import io.zmux.ManualClock;
import io.zmux.MemberId;
import io.zmux.OpenRequest;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.RuntimeConfig;
import io.zmux.SessionEvent;
import io.zmux.SessionId;
import io.zmux.SessionTestSupport;
import io.zmux.ShapingConfig;
import io.zmux.Tracer;
import io.zmux.ZmuxSession;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.internal.core.Time;
import io.zmux.carrier.HandshakeShaper;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import java.io.IOException;
import java.net.SocketException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class ControllerSettlementTest {
    private static final CarrierKind KIND = CarrierKind.STREAMING;
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());
    private static final Duration GUARD = Duration.ofSeconds(5);

    @SuppressWarnings("try") // The assertion observes shutdown before automatic resource cleanup.
    @Test void takeoverAndReleaseFinishOldWorkBeforeReturningProtocolReservations() throws Exception {
        for (boolean takeover : new boolean[] {true, false}) {
            var clock = new ManualClock();
            var domain = clock.domain();
            var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
            var holdOpener = new CompletableFuture<Void>();
            var entered = new CompletableFuture<OpenRequest>();
            var candidate = candidate("old", 0, request -> {
                entered.complete(request);
                holdOpener.join();
                return new CarrierOpener.Opened(List.of(), new SocketException("late opener failure"));
            });
            try (var loops = EventLoops.create(2); var fixture = fixture(loops, clock, domain);
                 var oldDomain = controller("old-settlement-" + takeover, domain, cache, List.of(candidate));
                 var newDomain = controller("new-settlement-" + takeover, domain, cache, List.of())) {
                var session = fixture.client;
                var old = oldDomain.manage(session, target(candidate.id()), ManageOptions.DEFAULT);
                try {
                    var request = get(entered);
                    var before = SessionTestSupport.observe(old, snapshot -> snapshot.attempts().contains(request.attempt())
                            && snapshot.occupancy().bindingOpeners() == 1);
                    assertEquals(1, before.occupancy().domainCleanup());
                    var reserved = event(session, SessionEvent.BatchReserved.class, e -> e.generation() == old.generation());
                    var started = event(session, SessionEvent.AttemptStarted.class, e -> e.batch() == reserved.batch());
                    assertEquals(request.attempt(), started.attempt().id());
                    assertEquals(1, session.membership().capacity().reserved());

                    if (takeover) {
                        var next = newDomain.takeOver(old, SessionTarget.builder(0).build(), ManageOptions.DEFAULT);
                        assertEquals(0, next.snapshot().occupancy().bindingOpeners());
                        assertEquals(0, next.snapshot().occupancy().domainCleanup());
                    } else old.release();
                    assertEquals(0, session.membership().capacity().reserved());
                    var ended = event(session, SessionEvent.AttemptEnded.class, e -> e.batch() == reserved.batch());
                    assertEquals(Attempt.Disposition.CANCELLED, ended.attempt().disposition());
                    assertEquals(old.generation(), ended.attempt().generation());
                    assertEquals(reserved.batch(), ended.attempt().batch());
                    var rollback = event(session, SessionEvent.BatchRolledBack.class, e -> e.batch() == reserved.batch());
                    assertEquals(old.generation(), rollback.generation());
                    if (takeover) {
                        var installed = event(session, SessionEvent.TargetChanged.class, e -> e.predecessor() != null);
                        assertEquals(old.generation() + 1, installed.generation());
                    }
                    oldDomain.close();
                    assertFalse(oldDomain.done().isDone());
                } finally {
                    holdOpener.complete(null);
                }
                get(oldDomain.done());
                assertEquals(0, cache.score(candidate.cacheKey(), KIND, "").attempts());
                assertEquals(0, cache.retryMetrics(candidate.cacheKey(), KIND, "").faults());
                assertNull(cache.retryMetrics(candidate.cacheKey(), KIND, "").recoveryRetryAt());
            }
        }
    }

    @Test void staggerAndDeadlineBelongToTheRecoveryTransaction() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var a = new CompletableFuture<OpenRequest>();
        var b = new CompletableFuture<OpenRequest>();
        var c = new CompletableFuture<OpenRequest>();
        var returnA = new CompletableFuture<Void>();
        var returnB = new CompletableFuture<Void>();
        var returnC = new CompletableFuture<Void>();
        var ends = new java.util.concurrent.LinkedBlockingQueue<SessionEvent.AttemptEnded>();
        var candidates = List.of(
                candidate("a", 0, hanging(a, returnA)),
                candidate("b", 1, request -> {
                    b.complete(request);
                    returnB.join();
                    return new CarrierOpener.Opened(List.of(), new SocketException("only b failed"));
                }),
                candidate("c", 2, hanging(c, returnC)));
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 5)
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                .multipath(SessionTestSupport.paths(5).resumeTimeout(Duration.ofMinutes(2)).build())
                .hooks(Hooks.builder().tracer(new Tracer() {
                         @Override public void event(SessionId session, SessionEvent event) {
                             if (event instanceof SessionEvent.AttemptEnded ended) ends.add(ended);
                         }
                     }).build()).build());
             var controller = controller("shared-race", domain, cache, candidates)) {
            var session = fixture.client;
            session.pipes().getFirst().abort();
            SessionTestSupport.awaitCapacity(session, view -> view.covered() == Directions.NONE);
            long origin = clock.now();
            Duration stagger = Duration.ofNanos(BootstrapRace.STAGGER_NANOS);
            var timeout = SessionController.Limits.DEFAULT.attemptTimeout();
            try (var control = controller.manage(session, SessionTarget.builder(0).build(), ManageOptions.DEFAULT)) {
                var first = get(a);
                assertEquals(timeout, first.timeout());
                long secondDue = origin + stagger.toNanos();
                SessionTestSupport.observe(control, view -> Long.valueOf(secondDue).equals(view.nextRetry()));
                get(clock.whenDueBy(secondDue));
                clock.advance(stagger);
                var second = get(b);
                assertEquals(timeout.minus(stagger), second.timeout());
                SessionTestSupport.observe(control, view -> view.attempts().containsAll(List.of(first.attempt(), second.attempt())));
                returnB.complete(null);
                long thirdDue = origin + 2 * stagger.toNanos();
                SessionTestSupport.observe(control, view -> view.attempts().equals(List.of(first.attempt()))
                        && Long.valueOf(thirdDue).equals(view.nextRetry()));
                get(clock.whenDueBy(thirdDue));
                assertFalse(c.isDone());
                clock.advance(stagger);
                var third = get(c);
                assertEquals(timeout.minus(stagger.multipliedBy(2)), third.timeout());

                var reserved = event(session, SessionEvent.BatchReserved.class, e -> e.generation() == control.generation());
                assertEquals(origin + timeout.toNanos(), reserved.deadline());
                var startC = event(session, SessionEvent.AttemptStarted.class, e -> e.attempt().id() == third.attempt());
                assertEquals(reserved.batch(), startC.batch());
                assertEquals(thirdDue, startC.at());
                // The reservation count is session-wide. Keep later recovery batches
                // from reserving work before we observe this batch's release.
                long later = origin + timeout.multipliedBy(2).toNanos();
                for (var candidate : candidates) control.setDialAfter(candidate.id(), later);
                clock.advance(timeout.minus(stagger.multipliedBy(2)));
                var results = new java.util.HashMap<Long, SessionEvent.AttemptEnded>();
                while (results.size() < 3) {
                    var ended = ends.poll(5, TimeUnit.SECONDS);
                    assertNotNull(ended);
                    results.put(ended.attempt().id(), ended);
                }
                for (var attempt : List.of(first, third)) {
                    var expired = results.get(attempt.attempt());
                    assertEquals(Attempt.Disposition.DEADLINE, expired.attempt().disposition());
                    assertEquals(reserved.deadline(), expired.at());
                    assertEquals(reserved.batch(), expired.batch());
                }
                var rollback = event(session, SessionEvent.BatchRolledBack.class, e -> e.batch() == reserved.batch());
                assertEquals(CapacityChange.Status.EXPIRED, rollback.reason());
                assertEquals(0, session.membership().capacity().reserved());
            } finally {
                returnA.complete(null);
                returnB.complete(null);
                returnC.complete(null);
            }
        }
    }

    @Test void stalePlansCannotAdvanceEpochOrChangeDialAfter() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4));
             var first = controller("old-epoch", ClockDomain.system(), null, List.of());
             var next = controller("new-epoch", ClockDomain.system(), null, List.of())) {
            var session = fixture.client;
            var old = first.manage(session, SessionTarget.builder(0).build(), ManageOptions.DEFAULT);
            long epoch = session.membership().capacity().epoch();
            var member = session.membership().capacity().members().getFirst().id();
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            SessionControl installed;
            synchronized (old) {
                // Install the observer before the worker can publish this target's first plan.
                old.awaitSnapshotChange(old.snapshot()).thenAccept(view -> {
                    if (view.targetRevision() != 1) return;
                    entered.complete(null);
                    release.join();
                });
                old.setTarget(SessionTarget.builder(1).replace(List.of(new SessionTarget.Replacement("epoch", Set.of(member), epoch + 1, List.of()))).build());
            }
            try {
                get(entered);
                installed = next.takeOver(old, SessionTarget.builder(0).build(), ManageOptions.DEFAULT);
            } finally {
                release.complete(null);
            }
            var stale = new Object();
            assertSame(stale, old.fence().submit(op -> {
                io.zmux.control.Ports.ACCESS.driver(session).core().advanceEpoch();
                return null;
            }, stale));
            assertEquals(epoch, session.membership().capacity().epoch());
            assertThrows(SessionController.StaleBindingException.class, () -> old.setDialAfter("unused", 42));
            assertEquals(old.generation() + 1, installed.generation());
        }
    }

    @Test void takeoverUsesOwnerRevisionEvenWithAnUnpublishedSnapshot() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4));
             var first = controller("revision-first", ClockDomain.system(), null, List.of());
             var next = controller("revision-next", ClockDomain.system(), null, List.of())) {
            var old = first.manage(fixture.client, SessionTarget.builder(0).build(), ManageOptions.DEFAULT);
            var member = fixture.client.membership().capacity().members().getFirst();
            var pipe = member.paths().getFirst();
            synchronized (old) {
                old.setTarget(SessionTarget.builder(1).build());
                assertEquals(0, old.snapshot().targetRevision());
                var stale = qualityTarget(old.generation(), 0, member, pipe);
                var valid = qualityTarget(old.generation(), 1, member, pipe);
                assertThrows(SessionController.StaleDecisionException.class, () -> next.takeOver(old, stale, ManageOptions.DEFAULT));
                assertEquals(valid.revision(), next.takeOver(old, valid, ManageOptions.DEFAULT).snapshot().targetRevision());
            }
        }
    }

    @Test void authenticatedReplyIsReportedBeforeConfirmShapingAndSurvivesTakeover() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var shaping = new CompletableFuture<Long>();
        var unblock = new CompletableFuture<Void>();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(clock,
                SessionTestSupport.configBuilder(loops, 4)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .shaping(ShapingConfig.builder().handshakeShaper(view -> {
                            if (view.handshake().equals("join") && view.message().equals("confirm")) {
                                shaping.complete(clock.now());
                                unblock.join();
                            }
                            return HandshakeShaper.UnitPlan.NONE;
                        }).build()).build())) {
            var candidate = candidate("proof", 0, SessionTestSupport.memoryOpener(fixture.listener, (attachment, io) -> io));
            try (var first = controller("proof-first", domain, cache, List.of(candidate));
                 var next = controller("proof-next", domain, cache, List.of())) {
                var old = first.manage(fixture.client, target(candidate.id()), ManageOptions.DEFAULT);
                try {
                    long at = get(shaping);
                    assertEquals(1, cache.score(candidate.cacheKey(), KIND, "").attempts());
                    clock.advance(Duration.ofSeconds(1));
                    assertEquals(Duration.ofNanos(clock.now() - at), cache.score(candidate.cacheKey(), KIND, "").age());
                    next.takeOver(old, SessionTarget.builder(0).build(), ManageOptions.DEFAULT);
                    var ended = event(fixture.client, SessionEvent.AttemptEnded.class, e -> e.generation() == old.generation());
                    assertEquals(Attempt.Disposition.CANCELLED, ended.attempt().disposition());
                    assertEquals(1, cache.score(candidate.cacheKey(), KIND, "").attempts());
                } finally {
                    unblock.complete(null);
                }
            }
        }
    }

    @Test void aTransportFailureAfterReplyChargesCooldownWithoutAnotherHandshake() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var socketFailure = new SocketException("Confirm write failed");
        try (var loops = EventLoops.create(2); var fixture = fixture(loops, clock, domain)) {
            var opener = SessionTestSupport.memoryOpener(fixture.listener, (attachment, io) -> {
                AtomicInteger writes = new AtomicInteger();
                return PipeIo.of(io.reader(), new PipeWriter() {
                    @Override public void write(io.zmux.carrier.OutboundBatch bytes, Completion done) {
                        if (writes.incrementAndGet() == 2) done.failed(socketFailure);
                        else io.writer().write(bytes, done);
                    }
                    @Override public void close() { io.writer().close(); }
                    @Override public void abort(Throwable error) { io.writer().abort(error); }
                });
            });
            var candidate = candidate("confirm-fault", 0, opener);
            try (var controller = controller("confirm-fault", domain, cache, List.of(candidate))) {
                controller.manage(fixture.client, target(candidate.id()), ManageOptions.DEFAULT);
                var ended = event(fixture.client, SessionEvent.AttemptEnded.class, e -> true);
                assertEquals(Attempt.Disposition.CONFIRMATION_FAILED, ended.attempt().disposition());
                assertEquals(1, cache.retryMetrics(candidate.cacheKey(), KIND, "").faults());
                var score = cache.score(candidate.cacheKey(), KIND, "");
                assertEquals(1, score.attempts());
                assertEquals(1, score.successWeight());
            }
        }
    }

    @Test void openerErrorIsTerminalAtTheCurrentClockCut() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var sampling = new CompletableFuture<Void>();
        var releaseSample = new CompletableFuture<Void>();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain, sampleWith(() -> {
            sampling.complete(null);
            releaseSample.join();
            return 0.5;
        }));
        var failure = new AssertionError("host opener");
        var candidate = candidate("assertion", 0, request -> { throw failure; });
        try (var loops = EventLoops.create(2); var fixture = fixture(loops, clock, domain);
             var controller = controller("opener-error", domain, cache, List.of(candidate))) {
            fixture.client.pipes().getFirst().abort();
            SessionTestSupport.awaitCapacity(fixture.client, view -> view.covered() == Directions.NONE);
            long origin = clock.now();
            try (var control = controller.manage(fixture.client, SessionTarget.builder(0).build(), ManageOptions.DEFAULT)) {
                SessionEvent.AttemptEnded ended;
                try {
                    get(sampling);
                    ended = event(fixture.client, SessionEvent.AttemptEnded.class, e -> true);
                    assertEquals(origin, ended.at());
                    assertEquals(Attempt.Disposition.HOOK_FAILED, ended.attempt().disposition());
                    assertSame(failure, ended.attempt().error());
                    assertEquals(Duration.ZERO, cache.retryMetrics(candidate.cacheKey(), KIND, "").recoverySampled());
                    assertEquals(0, cache.score(candidate.cacheKey(), KIND, "").cooldownLevel());
                } finally {
                    releaseSample.complete(null);
                }
                // The result can arrive while the sampler still holds the draw. Advance
                // to the deadline the controller publishes once that draw is committed.
                long retry = SessionTestSupport.observe(control, view -> view.nextRetry() != null).nextRetry();
                assertEquals(retry, cache.retryMetrics(candidate.cacheKey(), KIND, "").recoveryRetryAt());
                clock.advance(Duration.ofNanos(retry - clock.now()));
                var again = event(fixture.client, SessionEvent.AttemptEnded.class, e -> e.attempt().id() != ended.attempt().id());
                assertEquals(retry, again.at());
                assertEquals(Attempt.Disposition.HOOK_FAILED, again.attempt().disposition());
                assertTrue(fixture.client.membership().capacity().members().stream().noneMatch(m -> candidate.id().equals(m.candidate())));
            }
        }
    }

    @Test void planningAndReservationApplyTheSameGraceCap() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var opened = new CompletableFuture<Void>();
        var candidate = candidate("held", 0, request -> { opened.complete(null); throw new AssertionError("host opener"); });
        try (var loops = EventLoops.create(2); var fixture = fixture(loops, clock, domain);
             var controller = controller("grace-cap", domain, cache, List.of(candidate))) {
            fixture.client.pipes().getFirst().abort();
            SessionTestSupport.awaitCapacity(fixture.client, view -> view.covered() == Directions.NONE);
            try (var control = controller.manage(fixture.client, SessionTarget.builder(0).build(), ManageOptions.DEFAULT)) {
                opened.get(5, java.util.concurrent.TimeUnit.SECONDS);
                long timeout = Time.nanos(controller.timeout());
                var owner = new CompletableFuture<Long>();
                io.zmux.control.Ports.ACCESS.driver(fixture.client).post(() -> owner.complete(io.zmux.control.Ports.ACCESS.driver(fixture.client).core().recoveryCutoff(timeout)));
                long reserved = owner.get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertNotEquals(Time.NEVER, reserved);
                long planned = control.recoveryCutoff();
                for (int i = 0; planned != reserved && i < 500; i++) {
                    Thread.sleep(10); // the suspension watch registers on the owner
                    planned = control.recoveryCutoff();
                }
                assertEquals(reserved, planned);
            }
        }
    }

    @Test void bootstrapChecksPhysicalLayoutAndKeepsIdentityThroughUnknownBindings() throws Exception {
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        pair[0] = pair[0].withCarrier(KIND);
        CarrierOpener unopened = request -> { throw new AssertionError("unexpected opener"); };
        var duplex = candidate("first", 0, unopened);
        var split = Candidate.builder(duplex.id(), KIND, unopened).cacheKey(duplex.cacheKey()).layout(List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()),
                        new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()))).build();
        var bootstrapOnly = Candidate.builder(duplex.id(), KIND, unopened).cacheKey(duplex.cacheKey()).layout(List.of()).build();
        var incompatible = Candidate.builder(duplex.id(), KIND, unopened).cacheKey("different-key").layout(List.of(DUPLEX)).build();
        var domain = ClockDomain.system();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4), pair);
             var first = controller("member-origin", domain, null, List.of(bootstrapOnly));
             var splitDomain = controller("member-split", domain, null, List.of(split));
             var unknown = controller("member-unknown", domain, null, List.of());
             var wrong = controller("member-incompatible", domain, null, List.of(incompatible))) {
            var session = fixture.client;
            var target = SessionTarget.builder(0).build();
            assertThrows(IllegalArgumentException.class, () -> splitDomain.manage(session, target, ManageOptions.builder().claim(new MemberClaim(split.id(), List.of(PipeId.BOOTSTRAP))).build()));
            assertEquals("", session.membership().capacity().members().getFirst().candidate());
            var attributed = first.manage(session, target, ManageOptions.builder().claim(new MemberClaim(duplex.id(), List.of(PipeId.BOOTSTRAP))).build());
            var intermediate = unknown.takeOver(attributed, target, ManageOptions.DEFAULT);
            // A different cache key is no conflict: the key is the registration's to change (rekeyCandidates).
            var rekeyed = wrong.takeOver(intermediate, target, ManageOptions.DEFAULT);
            assertEquals(duplex.id(), rekeyed.snapshot().capacity().members().getFirst().candidate());
            assertEquals(duplex.id(), first.takeOver(rekeyed, target, ManageOptions.DEFAULT).snapshot().capacity().members().getFirst().candidate());
        }
    }

    @Test void splitFaultsBeforeFullCoverageHaveDistinctPhysicalEpisodes() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var split = Candidate.builder("split", KIND, request -> { throw new AssertionError("unexpected opener"); }).canStart(false).layout(List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()),
                        new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()))).build();
        try (var loops = EventLoops.create(2); var fixture = fixture(loops, clock, domain);
             var controller = controller("partial-fault", domain, cache, List.of(split))) {
            var carrier = new Object();
            var reused = new IOException("reused carrier cause");
            var first = new io.zmux.carrier.CarrierFaultException(new io.zmux.carrier.CarrierFaultException.Episode(carrier), reused);
            var second = new io.zmux.carrier.CarrierFaultException(new io.zmux.carrier.CarrierFaultException.Episode(carrier), reused);
            io.zmux.control.Ports.ACCESS.run(fixture.client, op -> {
                var feedback = new MemberFeedback(controller, fixture.client);
                var events = List.of(first, first, second);
                for (int i = 0; i < events.size(); i++) {
                    var error = events.get(i);
                    var episode = io.zmux.carrier.CarrierFaultException.episodeOf(error);
                    feedback.observe(new io.zmux.internal.core.SessionCapacity.MemberHealth(
                            new MemberId(41 + i), "split", Directions.BOTH,
                            Directions.NONE, Directions.NONE, domain.now(), true, true, episode));
                }
                return null;
            });
            assertEquals(2, cache.retryMetrics("split", KIND, "").faults());
        }
    }

    @Test void aSuppressionSurvivesReservationAndTakeoverUntilTheOpportunityEnds() {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var candidate = candidate("suppressed", 0, request -> { throw new AssertionError(); });
        var hostGate = new java.util.concurrent.atomic.AtomicLong(domain.now() + 1);
        try (var first = controller("suppression-first", domain, cache, List.of(candidate));
             var next = controller("suppression-next", domain, cache, List.of(candidate))) {
            var predecessor = first.new Owner();
            predecessor.recoveryDemand(Set.of(candidate));
            assertNull(predecessor.acquire(candidate, true, 1, false, hostGate::get, Long.MAX_VALUE).lease());
            hostGate.set(0);
            try (var reserved = predecessor.acquire(candidate, true, 1, false, hostGate::get, Long.MAX_VALUE).lease()) {
                assertNotNull(reserved);
                hostGate.set(domain.now() + 1);
                assertFalse(reserved.start());
            }
            var successor = next.new Owner();
            successor.recoveryDemand(Set.of(candidate));
            successor.inheritOpportunities(predecessor, SessionTarget.builder(0).build(), SessionTarget.builder(0).build());
            predecessor.recoveryDemand(Set.of());
            assertNull(successor.acquire(candidate, true, 1, false, hostGate::get, Long.MAX_VALUE).lease());
            assertEquals(1L, cache.retryMetrics(candidate.cacheKey(), KIND, "").suppressions().get(SessionControl.Blocking.DIAL_AFTER));

            successor.recoveryDemand(Set.of());
            successor.recoveryDemand(Set.of(candidate));
            assertNull(successor.acquire(candidate, true, 1, false, hostGate::get, Long.MAX_VALUE).lease());
            assertEquals(2L, cache.retryMetrics(candidate.cacheKey(), KIND, "").suppressions().get(SessionControl.Blocking.DIAL_AFTER));
            successor.recoveryDemand(Set.of());
        }
    }

    @Test void recoverySamplerCanReadCacheAndUsesTheFailureCommitTime() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var entered = new CompletableFuture<Void>();
        var sample = new CompletableFuture<Void>();
        var reference = new java.util.concurrent.atomic.AtomicReference<CarrierCache>();
        var config = CarrierCache.Config.DEFAULT;
        var cache = new CarrierCache(config, domain, sampleWith(() -> {
            reference.get().score("sample", KIND, "");
            entered.complete(null);
            sample.join();
            return 0.5;
        }));
        reference.set(cache);
        var key = new CarrierCache.Key("sample", KIND, "");
        var demand = new Object();
        cache.recoveryDemand(key, demand, true);
        try (var permit = cache.acquire(key.key(), key.kind(), key.variant(), true, () -> 0, Long.MAX_VALUE).attempt()) {
            assertTrue(permit.start());
            long at = domain.now();
            var settled = permit.terminal(false, true, at);
            try {
                get(entered);
                clock.advance(Duration.ofMillis(200));
                assertEquals(CarrierCache.Suppression.ALREADY_IN_FLIGHT, cache.admission(key.key(), key.kind(), key.variant(), true));
            } finally {
                sample.complete(null);
            }
            get(settled);
            assertEquals(at + Duration.ofMillis(500).toNanos(),
                    cache.retryMetrics(key.key(), key.kind(), key.variant()).recoveryRetryAt());
        } finally {
            cache.recoveryDemand(key, demand, false);
        }
    }

    private static SessionTarget qualityTarget(long generation, long revision, CapacitySnapshot.Member member,
                                               CapacitySnapshot.Path pipe) {
        var input = new SessionTarget.QualityInput(generation, revision, member.id(), pipe.pipe(), Direction.OUTBOUND,
                pipe.health().send().evidenceGeneration(), SessionTarget.QualityInput.Field.HEALTH, 0, 0, 0, null, 0);
        return SessionTarget.builder(3).replace(List.of(new SessionTarget.Replacement("evidence", Set.of(member.id()), 0, List.of(input)))).build();
    }

    private static CarrierOpener hanging(CompletableFuture<OpenRequest> start, CompletableFuture<Void> hold) {
        return request -> {
            start.complete(request);
            hold.join();
            return new CarrierOpener.Opened(List.of());
        };
    }

    private static Candidate candidate(String id, int tier, CarrierOpener opener) {
        return Candidate.builder(id, KIND, opener).tier(tier).canStart(false).layout(List.of(DUPLEX)).build();
    }

    private static SessionTarget target(String id) {
        var quota = SessionTarget.Quota.builder("duplex").count(1).directions(Directions.BOTH).candidates(List.of(id)).build();
        return SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
    }

    private static SessionController controller(String name, ClockDomain domain, CarrierCache cache, List<Candidate> list) {
        return new SessionController(SessionController.Options.builder(name, list).cache(cache).clockDomain(domain).build());
    }

    private static SessionTestSupport.Fixture fixture(EventLoops loops, ManualClock clock, ClockDomain domain) throws Exception {
        return new SessionTestSupport.Fixture(clock, SessionTestSupport.configBuilder(loops, 5)
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                .multipath(SessionTestSupport.paths(5).resumeTimeout(Duration.ofMinutes(2)).build()).build());
    }

    private static <T> T get(CompletableFuture<T> future) throws Exception {
        return future.get(GUARD.toNanos(), TimeUnit.NANOSECONDS);
    }

    private static java.util.function.DoubleSupplier sampleWith(java.util.function.DoubleSupplier sample) {
        return sample;
    }

    private static <T extends SessionEvent> T event(ZmuxSession session, Class<T> type, Predicate<T> filter) throws IOException {
        for (;;) {
            var event = session.nextEvent(GUARD);
            if (type.isInstance(event) && filter.test(type.cast(event))) return type.cast(event);
        }
    }
}
