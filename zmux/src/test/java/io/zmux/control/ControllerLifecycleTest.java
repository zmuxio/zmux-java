package io.zmux.control;

import io.zmux.AccountingPolicy;
import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.AuthorizeJoin;
import io.zmux.CapacityChange;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ChangeRequest;
import io.zmux.DirectionHealth;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.ListenerLimits;
import io.zmux.ManualClock;
import io.zmux.MemberSpec;
import io.zmux.MultipathConfig;
import io.zmux.PipeAuth;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.PipeRefusedException;
import io.zmux.Role;
import io.zmux.RuntimeConfig;
import io.zmux.SessionClosedException;
import io.zmux.SessionError;
import io.zmux.SessionTestSupport;
import io.zmux.TestAddr;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;

import io.zmux.carrier.CarrierHalfSource;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ControllerLifecycleTest {
    private static final CarrierKind KIND = CarrierKind.STREAMING;
    private static final String KEY = "route";

    @Test void recoveryRanksAtOneClockReadingUnderEveryChoice() {
        for (var choice : SessionController.Choice.values()) {
            var clock = ManualClock.cacheOnly(Instant.EPOCH);
            var domain = clock.domain();
            var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain,
                    () -> 1);
            var layout = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
            CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
            var candidates = Stream.of("a", "b", "c", "d", "e", "f", "standby-a", "standby-b").map(id ->
                    Candidate.builder(id, KIND, unused).tier(id.equals("f") ? 1 : 0).standby(id.startsWith("standby-")).canStart(false).layout(layout).build()).toList();
            var options = SessionController.Options.builder("ordering-" + choice, candidates).choice(choice).cache(cache).clockDomain(domain).build();
            try (var controller = new SessionController(options)) {
                cache.report("c", KIND, "", CarrierCache.Outcome.USABLE);
                cache.report("e", KIND, "", CarrierCache.Outcome.FAILED);
                cache.report("f", KIND, "", CarrierCache.Outcome.FAILED);
                clock.advance(Duration.ofNanos(1));
                cache.report("d", KIND, "", CarrierCache.Outcome.FAILED);
                cache.report("standby-b", KIND, "", CarrierCache.Outcome.FAILED);
                clock.advance(Duration.ofNanos(1));
                cache.report("standby-a", KIND, "", CarrierCache.Outcome.FAILED);
                cache.report("standby-a", KIND, "", CarrierCache.Outcome.PERFORMANCE,
                        CarrierCache.Observation.NOW.withRtt(Duration.ofMillis(1)).withRate(10_000_000L));
                var ranks = controller.ranked(List.of("standby-b", "standby-a", "f", "e", "d", "c", "b", "a"), true, clock.now());
                assertEquals(List.of("c", "a", "b", "e", "d", "f", "standby-a", "standby-b"),
                        ranks.stream().map(Candidate::id).toList());
            }
        }
    }

    @Test void aliasesAndChangingOwnersKeepOneLiveRecoverySequence() {
        var domain = ManualClock.cacheOnly(Instant.EPOCH).domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain,
                () -> 1);
        var layout = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
        CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
        var a = Candidate.builder("a", KIND, unused).cacheKey(KEY).canStart(false).layout(layout).build();
        var b = Candidate.builder("b", KIND, unused).cacheKey(KEY).canStart(false).layout(layout).build();
        var options = SessionController.Options.builder("aliases", List.of(a, b)).cache(cache).clockDomain(domain).build();
        try (var controller = new SessionController(options)) {
            var old = controller.new Owner();
            var next = controller.new Owner();
            old.recoveryDemand(Set.of(a, b));
            try (var permit = cache.acquire(KEY, KIND, "", true, () -> 0, Long.MAX_VALUE).attempt()) {
                assertTrue(permit.start());
                old.recoveryDemand(Set.of(b));
                next.recoveryDemand(Set.of(a));
                old.recoveryDemand(Set.of());
                permit.terminal(false, true, domain.now()).join();
            }
            assertEquals(Duration.ofSeconds(1), cache.retryMetrics(KEY, KIND, "").recoverySampled());
            next.recoveryDemand(Set.of(a, b));
            next.recoveryDemand(Set.of(b));
            assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, cache.admission(KEY, KIND, "", true));
            next.recoveryDemand(Set.of());
            assertNull(cache.admission(KEY, KIND, "", true));
        }
    }

    @Test void recoveryCadenceAdvancesAtEqualityAndDiscardsTheLastDemand() {
        var clock = ManualClock.cacheOnly(Instant.EPOCH);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, clock.domain(),
                () -> 1);
        var key = new CarrierCache.Key(KEY, KIND, "");
        var owner = new Object();
        cache.recoveryDemand(key, owner, true);
        cache.report(KEY, KIND, "", CarrierCache.Outcome.FAILED);
        assertNull(cache.acquire(KEY, KIND, "", false, () -> 0, Long.MAX_VALUE).attempt());
        for (int seconds : new int[]{1, 2, 4, 8, 16, 32, 60, 60}) {
            try (var permit = cache.acquire(KEY, KIND, "", true, () -> 0, Long.MAX_VALUE).attempt()) {
                assertTrue(permit.start());
                permit.terminal(false, true, clock.now()).join();
            }
            clock.advance(Duration.ofSeconds(seconds).minusNanos(1));
            assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, cache.admission(KEY, KIND, "", true));
            clock.advance(Duration.ofNanos(1));
            assertNull(cache.admission(KEY, KIND, "", true));
        }
        cache.recoveryDemand(key, owner, false);
        assertNull(cache.retryMetrics(KEY, KIND, "").recoveryRetryAt());
    }

    @Test void obsoleteRecoveryReturnsTheReservationToAnotherControllerWithoutInvokingItsOpener() throws Exception {
        var clock = ManualClock.cacheOnly(Instant.EPOCH);
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var member = new MemberSpec(KEY, List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults())));
        var invoked = new CompletableFuture<Void>();
        CarrierOpener opener = request -> {
            invoked.complete(null);
            throw new java.io.IOException("unexpected opener start");
        };
        var candidate = Candidate.builder(KEY, KIND, opener).canStart(false).layout(member.attachments()).build();
        var candidates = List.of(candidate);
        var choice = SessionController.Choice.STATIC;
        cache.report(KEY, KIND, "", CarrierCache.Outcome.FAILED);
        clock.advance(Duration.ofSeconds(5));
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4).multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build());
             var first = new SessionController(SessionController.Options.builder("obsolete-probe", candidates).choice(choice).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).cache(cache).clockDomain(domain).build());
             var second = new SessionController(SessionController.Options.builder("available-probe", candidates).choice(choice).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).cache(cache).clockDomain(domain).build())) {
            SessionTestSupport.leaveReceiveOnly(fixture);
            var observed = fixture.client.membership().capacity();
            var request = ChangeRequest.builder(observed.policyRevision(), observed.observed(), Duration.ofSeconds(10)).add(List.of(member)).build();
            var admitted = Transaction.begin(fixture.client, request, first.new Owner(), candidate, true, () -> 0, null, null);
            var secondOwner = second.new Owner();
            assertNotNull(admitted.change());
            try (var change = admitted.change(); var lease = change.controllerLease()) {
                assertNotNull(lease);
                assertNull(secondOwner.acquire(candidate, true, member.attachments().size(), false, () -> 0, Long.MAX_VALUE).lease());
                change.cancel();
                change.done().get(5, TimeUnit.SECONDS);
                assertFalse(lease.started());
                assertFalse(invoked.isDone());
            }
            try (var lease = secondOwner.acquire(candidate, true, member.attachments().size(), false, () -> 0, Long.MAX_VALUE).lease()) {
                assertNotNull(lease);
                assertTrue(lease.start());
            }
        }
    }

    @Test void dialAfterRechecksReservationsAtOpenerEntry() {
        var clock = ManualClock.cacheOnly(Instant.EPOCH);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, clock.domain());
        cache.report(KEY, KIND, "", CarrierCache.Outcome.FAILED);
        clock.advance(Duration.ofSeconds(5));
        var after = new java.util.concurrent.atomic.AtomicLong();
        try (var reserved = cache.acquire(KEY, KIND, "", true, after::get, Long.MAX_VALUE).attempt()) {
            assertNotNull(reserved);
            after.set(Duration.ofSeconds(70).toNanos());
            assertFalse(reserved.start());
            assertEquals(after.get(), reserved.blockedUntil());
        }
        // A different candidate may share the cache key and keep its own schedule.
        try (var independent = cache.acquire(KEY, KIND, "", true, () -> 0, Long.MAX_VALUE).attempt()) {
            assertNotNull(independent);
        }
        clock.advance(Duration.ofSeconds(65).minusNanos(1));
        assertNull(cache.acquire(KEY, KIND, "", true, after::get, Long.MAX_VALUE).attempt());
        clock.advance(Duration.ofNanos(1));
        for (int i = 0; i < 2; i++) {
            try (var ordinary = cache.acquire(KEY, KIND, "", true, after::get, Long.MAX_VALUE).attempt()) {
                assertNotNull(ordinary);
                assertTrue(ordinary.start());
            }
            clock.advance(Duration.ofNanos(1));
        }
        var metrics = cache.retryMetrics(KEY, KIND, "");
        assertEquals(2, metrics.attemptedStarts());
        assertFalse(metrics.suppressions().containsKey(SessionControl.Blocking.DIAL_AFTER));
    }

    @Test void closingUnsubscribesFromTheSharedCacheWhileAnOpenerStillHoldsItsSlot() {
        var cache = new CarrierCache();
        var candidate = Candidate.builder(KEY, KIND, request -> { throw new AssertionError("fixture holds the lease directly"); }).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
        var options = SessionController.Options.builder("cache-listener-removal", List.of(candidate)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).cache(cache).build();
        var controller = new SessionController(options);
        try (var lease = controller.new Owner().acquire(candidate, false, candidate.attachments().size(), false, () -> 0, Long.MAX_VALUE).lease()) {
            assertNotNull(lease);
            assertTrue(lease.start());
            controller.close();
            assertFalse(controller.done().isDone());
            var signal = controller.changes().after(controller.changes().version());
            cache.report(KEY, KIND, "", CarrierCache.Outcome.FAILED);
            assertFalse(signal.isDone());
        } finally {
            controller.close();
        }
        assertTrue(controller.done().isDone());
    }

    @Test void topologyAndAuthorizationApplyToConfirmedAttachments() throws Exception {
        try (var loops = EventLoops.create(2); var f = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var session = f.client;
            var before = session.membership().capacity();
            var specification = new MemberSpec(KEY, List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())));
            try (var change = session.membership().beginChange(ChangeRequest.builder(before.policyRevision(), before.observed(), Duration.ofSeconds(10)).add(List.of(specification)).build())) {
                var attempt = change.startMember(0, request -> {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    f.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    return new CarrierOpener.Opened(List.of(pair[0]));
                });
                var result = attempt.completion().get(5, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.CONFIRMED, result.disposition());
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
                PipeId id = result.pipes().getFirst();
                var local = session.pipes().stream().filter(p -> p.id().equals(id)).findFirst().orElseThrow();
                session.membership().setSessionPolicy(session.membership().sessionPolicy().withRevision(1).withTopology(Map.of(KEY, Directions.RECEIVE)));
                assertEquals(DirectionHealth.Reason.TOPOLOGY_EXCLUDED, local.health().orElseThrow().send().reason());
                assertEquals(Directions.RECEIVE, session.membership().capacity().members().stream()
                        .filter(member -> member.id().equals(result.member())).findFirst().orElseThrow().covered());
                var request = new CompletableFuture<AuthorizeJoin.Request>();
                var policy = f.server.membership().sessionPolicy().withRevision(1).withAuthorizeJoin(join -> {
                    request.complete(join);
                    return false;
                });
                f.server.membership().setSessionPolicy(policy);
                assertEquals(0, f.server.membership().capacity().authGeneration());
                assertFalse(f.server.membership().capacity().members().stream().filter(member -> member.pipes().contains(id))
                        .findFirst().orElseThrow().draining());
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                f.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                assertThrows(java.io.IOException.class, () -> session.addPipe(pair[0], PipeOptions.defaults()));
                assertEquals(0, request.get(5, TimeUnit.SECONDS).authGeneration());

                assertThrows(IllegalArgumentException.class,
                        () -> f.server.membership().setSessionPolicy(policy.withRevokeJoinAuthorization(true)));
                assertEquals(0, f.server.membership().capacity().authGeneration());
                assertTrue(f.server.membership().capacity().members().stream().anyMatch(member -> member.pipes().contains(id)));
                f.server.membership().setSessionPolicy(policy.withRevision(2).withRevokeJoinAuthorization(true));
                var revoked = f.server.membership().capacity();
                assertEquals(1, revoked.authGeneration());
                assertFalse(f.server.membership().sessionPolicy().revokeJoinAuthorization());
                // The peer can acknowledge retirement before the next snapshot.
                assertTrue(revoked.members().stream().noneMatch(member -> member.pipes().contains(id) && !member.draining()));
                assertEquals(Directions.BOTH, revoked.covered());
            }
        }
    }

    @Test void memoryBootstrapDoesNotSpendTheListenerDeadlineWaitingForTheClient() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var cfg = SessionTestSupport.config(loops, 3);
            var deadline = ListenerLimits.DEFAULT_FIRST_RECORD_TIMEOUT;
            try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
                var early = MemoryPipe.pair(Framing.BYTE_STREAM);
                var listening = new CompletableFuture<Void>();
                var reader = new PipeReader() {
                    @Override public void start(Sink sink) {
                        early[1].reader().start(sink);
                        listening.complete(null);
                    }
                    @Override public void close() { early[1].reader().close(); }
                };
                var handled = listener.adapter().handle(early[1].withHalves(reader, early[1].writer()),
                        JoinHint.inBand(TestAddr.peer("early")));
                listening.get(5, TimeUnit.SECONDS);
                SessionTestSupport.expire(loops, deadline, handled);
                assertEquals(1, listener.stats().timedOut());
                var failure = assertThrows(SessionClosedException.class, () -> Zmux.start(early[0], Role.CLIENT, cfg));
                assertInstanceOf(SessionError.PipesLost.class, failure.error());
            }

            try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
                var bootstrap = new io.zmux.internal.MemoryBootstrap();
                bootstrap.firstRecord.thenRun(() -> bootstrap.admit(listener));
                SessionTestSupport.advance(loops, deadline.toNanos()).get(5, TimeUnit.SECONDS);
                assertEquals(0, listener.stats().timedOut());
                try (var client = Zmux.start(bootstrap.client(), Role.CLIENT, cfg);
                     var server = listener.accept(Duration.ofSeconds(5))) {
                    assertFalse(client.closed().isDone());
                    assertNotNull(server);
                    assertEquals(1, listener.stats().sessions());
                }
            }
        }
    }

    @Test void accountingSurvivesProtocolRetirementAndWaitsForIoRelease() throws Exception {
        var closing = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var source = new CarrierHalfSource("spare", KIND, "test", "");
        try (var loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).accounting(new AccountingPolicy(true, 1, false)).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(3).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()).build();
            try (var fixture = new SessionTestSupport.Fixture(config)) {
                var excess = MemoryPipe.pair(Framing.BYTE_STREAM);
                var other = new CarrierHalfSource("other", KIND, "test", "");
                var handled = fixture.listener.adapter().handle(excess[1], JoinHint.inBand(null));
                assertThrows(PipeRefusedException.class, () -> fixture.client.addPipe(
                        excess[0].withCapabilities(caps -> caps.accountingSources(source, other)), PipeOptions.defaults()));
                handled.closed().get(5, TimeUnit.SECONDS);

                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var writer = new PipeWriter() {
                    @Override public void write(OutboundBatch batch, Completion done) { pair[0].writer().write(batch, done); }

                    @Override public void close() {
                        closing.complete(null);
                        release.join();
                        pair[0].writer().close();
                    }
                };
                fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                var pipe = fixture.client.addPipe(pair[0].withHalves(pair[0].reader(), writer).withCapabilities(caps -> caps.accountingSources(source, source)),
                        PipeOptions.defaults());
                var ticket = pipe.accounting().orElseThrow();
                try {
                    pipe.abort();
                    closing.get(5, TimeUnit.SECONDS);
                    assertFalse(ticket.completion().isDone());
                } finally {
                    release.complete(null);
                }
                var totals = ticket.completion().get(5, TimeUnit.SECONDS);
                assertEquals(pipe.id(), totals.pipe());
                assertEquals(source, totals.send().getFirst().source());
                assertTrue(totals.send().getFirst().records() > 0);
                assertEquals(0, totals.send().getFirst().activeBytes());
                assertTrue(totals.send().getFirst().retiredBytes() > 0);
                assertEquals(totals, ticket.snapshot());
            }
        }
    }
}
