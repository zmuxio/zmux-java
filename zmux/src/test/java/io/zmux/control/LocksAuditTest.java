package io.zmux.control;

import io.zmux.Admission;
import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ClockDomain;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.Hooks;
import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.ListenerLimits;
import io.zmux.Liveness;
import io.zmux.ManualClock;
import io.zmux.MemberSpec;
import io.zmux.OpenRequest;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.Preamble;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduling;
import io.zmux.SessionEvent;
import io.zmux.SessionId;
import io.zmux.SessionTestSupport;
import io.zmux.TestAddr;
import io.zmux.Timeouts;
import io.zmux.Tracer;
import io.zmux.Zmux;
import io.zmux.ZmuxListener;
import io.zmux.ZmuxSession;

import io.zmux.testutil.Watchdog;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.adapter.Handled;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Behaviour locks that a host relies on, numbered as in the locks audit. */
@Timeout(60)
class LocksAuditTest {
    private static final Duration WAIT = Duration.ofSeconds(30);

    private static SessionController controller(String name, List<Candidate> candidates,
                                                SessionController.Limits limits, CarrierCache cache, ClockDomain domain) {
        return new SessionController(SessionController.Options.builder(name + "-" + UUID.randomUUID(), candidates).limits(limits).cache(cache).clockDomain(domain).build());
    }

    /** Lock 3: a failed takeover leaves the previous binding working; a committed one makes it stale. */
    @Test void takeOverFailureLeavesTheBindingUntouched() throws Exception {
        var target = SessionTarget.builder(0).build();
        var otherClock = new ManualClock().domain();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4));
             var first = controller("first", List.of(), SessionController.Limits.DEFAULT, null, null);
             var full = controller("queue-full", List.of(), new SessionController.Limits(1, 4, 8, Duration.ofSeconds(10)), null, null);
             var foreign = controller("foreign-clock", List.of(), SessionController.Limits.DEFAULT, new CarrierCache(
                     CarrierCache.Config.DEFAULT, otherClock), otherClock);
             var second = controller("second", List.of(), SessionController.Limits.DEFAULT, null, null)) {
            var original = first.manage(fixture.client, target, ManageOptions.DEFAULT);
            // Another owner occupies the only pending slot.
            full.new Owner().enqueue();
            long generation = original.generation();
            Map<String, java.util.concurrent.Callable<SessionControl>> failures = Map.of(
                    "own binding", () -> first.takeOver(original, target, ManageOptions.DEFAULT),
                    "clock domain", () -> foreign.takeOver(original, target, ManageOptions.DEFAULT),
                    "queue full", () -> full.takeOver(original, target, ManageOptions.DEFAULT),
                    "unknown candidate", () -> second.takeOver(original, SessionTestSupport.sendRecoveryTarget("absent"), ManageOptions.DEFAULT));
            for (var failure : failures.entrySet()) {
                assertThrows(Exception.class, failure.getValue()::call, failure.getKey());
                assertEquals(generation, original.generation(), failure.getKey());
                original.setTarget(target);
                assertSame(original, io.zmux.control.Ports.ACCESS.binding(fixture.client).control.get(), failure.getKey());
            }
            var next = second.takeOver(original, target, ManageOptions.DEFAULT);
            assertEquals(generation + 1, next.generation());
            assertThrows(SessionController.StaleBindingException.class, () -> original.setTarget(target));
            assertThrows(SessionController.StaleBindingException.class, original::release);
            next.release();
        }
    }

    /** Lock 4: the opener request and the attempt carry the cause of the path that started it. */
    @Test void openerRequestsCarryTheirCause() throws Exception {
        assertEquals(Attempt.Cause.BOOTSTRAP, bootstrapCause());
        assertEquals(Attempt.Cause.GROWTH, controlledCause(false, false));
        assertEquals(Attempt.Cause.RECOVERY, controlledCause(true, false));
        assertEquals(Attempt.Cause.REPLACE, controlledCause(false, true));
        assertEquals(Attempt.Cause.MANUAL, manualCause());
    }

    private static Attempt.Cause bootstrapCause() throws Exception {
        var entered = new CompletableFuture<OpenRequest>();
        try (var loops = EventLoops.create(2)) {
            var config = SessionTestSupport.config(loops, 4);
            try (var listener = Zmux.listener(ListenerConfig.of(config))) {
                var candidate = Candidate.builder("boot", CarrierKind.STREAMING, request -> {
                            entered.complete(request);
                            // The listener gets the carrier with the client's first record, not before the client
                            // session exists: handed over here, its first-record timeout would run while this thread
                            // builds the client session, and a slow (cold) start ends the carrier with
                            // CONNECTION_CLOSE NO_ERROR after the listener's parameters, which wait for a reader.
                            var bootstrap = new io.zmux.internal.MemoryBootstrap();
                            bootstrap.firstRecord.thenRun(() -> bootstrap.admit(listener));
                            return new CarrierOpener.Opened(List.of(bootstrap.client()));
                        }).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
                try (var controller = controller("boot", List.of(candidate), SessionController.Limits.DEFAULT, null, null);
                     var session = controller.open(config, SessionTarget.builder(0).build()).session();
                     var peer = listener.accept(WAIT)) {
                    assertNotNull(peer);
                    var request = entered.get(30, TimeUnit.SECONDS);
                    assertEquals(CarrierOpener.Stage.BOOTSTRAP, request.stage());
                    assertFalse(session.isClosed());
                    return request.cause();
                }
            }
        }
    }

    /** A controlled Join: growth while covered, recovery of a missing direction, or a planned replacement. */
    private static Attempt.Cause controlledCause(boolean recovery, boolean replace) throws Exception {
        String key = recovery ? "recover" : replace ? "replace" : "grow";
        var cache = new CarrierCache();
        var entered = new CompletableFuture<OpenRequest>();
        var directions = recovery ? Directions.SEND : Directions.BOTH;
        var candidate = Candidate.builder(key, CarrierKind.STREAMING, request -> {
                    entered.complete(request);
                    return new CarrierOpener.Opened(List.of(), new IOException("dial failed"));
                }).canStart(false).layout(List.of(new AttachmentSpec(directions, PipeOptions.defaults()))).build();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4).multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build());
             var controller = controller(key, List.of(candidate), SessionController.Limits.DEFAULT.withMaximumOpeners(1),
                     cache, null)) {
            if (recovery) SessionTestSupport.leaveReceiveOnly(fixture);
            var quota = SessionTarget.Quota.builder(key).count(1).directions(directions).candidates(List.of(key)).build();
            var drained = replace ? List.of(new SessionTarget.Replacement("replace", Set.of(fixture.client.membership().capacity().members().getFirst().id()), 0, List.of())) : List.<SessionTarget.Replacement>of();
            var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group(key, List.of(quota),
                    SessionTarget.Rotation.NONE, 1))).replace(drained).build();
            try (var control = controller.manage(fixture.client, target, ManageOptions.DEFAULT)) {
                var request = entered.get(30, TimeUnit.SECONDS);
                assertEquals(CarrierOpener.Stage.JOIN, request.stage());
                assertEquals(directions, request.need());
                assertNotNull(control);
                if (!recovery && !replace) {
                    // The failed growth takes ordinary cooling; it never advances the recovery cadence.
                    SessionTestSupport.observe(control, view -> cache.score(key, CarrierKind.STREAMING, "").cooldownLevel() > 0);
                    assertEquals(Duration.ZERO, cache.retryMetrics(key, CarrierKind.STREAMING, "").recoveryNominal());
                }
                return request.cause();
            }
        }
    }

    private static Attempt.Cause manualCause() throws Exception {
        var entered = new CompletableFuture<OpenRequest>();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var spec = new MemberSpec("manual", List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())));
            try (var change = SessionTestSupport.change(fixture.client, spec, Set.of())) {
                var attempt = change.startMember(0, request -> {
                    entered.complete(request);
                    return new CarrierOpener.Opened(List.of(), new IOException("dial failed"));
                });
                assertEquals(Attempt.Cause.MANUAL, attempt.snapshot().cause());
                attempt.completion().get(30, TimeUnit.SECONDS);
                return entered.get(30, TimeUnit.SECONDS).cause();
            }
        }
    }

    /** A carrier half that counts its closes. */
    private static final class Counted {
        final AtomicInteger closes = new AtomicInteger();
        final CompletableFuture<Void> closed = new CompletableFuture<>();

        PipeIo wrap(PipeIo io) {
            PipeWriter writer = io.writer();
            PipeReader reader = io.reader();
            return io.withHalves(new PipeReader() {
                @Override public void start(Sink sink) { reader.start(sink); }
                @Override public void close() { reader.close(); }
            }, new PipeWriter() {
                @Override public void write(OutboundBatch batch, Completion completion) { writer.write(batch, completion); }
                @Override public void close() { count(); writer.close(); }
                @Override public void abort(Throwable cause) { count(); writer.abort(cause); }
            });
        }

        private void count() {
            closes.incrementAndGet();
            closed.complete(null);
        }

        /** After the setup's carrier release completed every close has run; exactly one did. */
        void assertOnce(Handled handled, String what) throws Exception {
            if (handled != null) handled.closed().get(30, TimeUnit.SECONDS);
            closed.get(30, TimeUnit.SECONDS);
            assertEquals(1, closes.get(), what);
        }
    }

    /** Lock 7: the listener owns a handed carrier from the call and closes it exactly once on every failure. */
    @Test void handlePipeClosesTheCarrierOnceOnEveryFailure() throws Exception {
        Map<String, Function<EventLoops, ListenerConfig>> configs = Map.of(
                "admission refusal", loops -> ListenerConfig.builder().session(SessionTestSupport.config(loops, 4))
                        .admission(Admission.builder(1, Admission.Decider.immediate((info, prefix) -> Admission.Decision.CLOSE))
                                .peekTimeout(WAIT).build()).build(),
                "not a zmux carrier", loops -> ListenerConfig.of(SessionTestSupport.config(loops, 4)),
                "source pending limit", loops -> ListenerConfig.builder().session(SessionTestSupport.config(loops, 4))
                        .limits(ListenerLimits.builder().maxPendingPerSource(2).build()).build(),
                "listener closed", loops -> ListenerConfig.of(SessionTestSupport.config(loops, 4)));
        for (var row : configs.entrySet()) {
            try (var loops = EventLoops.create(1)) {
                var listener = Zmux.listener(row.getValue().apply(loops));
                try {
                    if (row.getKey().equals("listener closed")) listener.close();
                    // Two silent carriers of the same source hold both its pending slots.
                    if (row.getKey().equals("source pending limit")) {
                        for (int i = 0; i < 2; i++) assertNotNull(handle(listener, MemoryPipe.pair(Framing.BYTE_STREAM)[1], row.getKey()));
                    }
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var counted = new Counted();
                    Handled handled = handle(listener, counted.wrap(pair[1]), row.getKey());
                    if (handled != null && Set.of("admission refusal", "not a zmux carrier").contains(row.getKey())) {
                        write(pair[0], new byte[] {(byte) 0xff, 0, 1, 2, 3, 4, 5, 6});
                        assertThrows(IOException.class, handled::awaitSetup, row.getKey());
                    }
                    counted.assertOnce(handled, row.getKey());
                } finally {
                    listener.close();
                }
            }
        }
    }

    /** Lock 7: a transform that declares no handshake runs in the first-record interval, whose end closes the carrier once. */
    @Test void aTransformWithoutAHandshakeRunsInTheFirstRecordInterval() throws Exception {
        var started = new CompletableFuture<PipeIo>();
        var established = new CompletableFuture<PipeIo>();
        Duration interval = Duration.ofMillis(500);
        try (var loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.builder().session(SessionTestSupport.config(loops, 4))
                     .limits(ListenerLimits.builder().firstRecordTimeout(interval).build()).inboundTransform((io, context) -> {
                         started.complete(io);
                         return established;
                     }).build())) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var handled = handle(listener, pair[1], "transform pending");
            assertNotNull(handled);
            started.get(20, TimeUnit.SECONDS);
            SessionTestSupport.expire(loops, interval, handled);
            assertTrue(established.isCancelled());
            assertEquals(1, listener.stats().timedOut());
        }
    }

    @Test void firstRecordTimeoutClosesTheCarrierOnce() throws Exception {
        try (var loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.of(SessionTestSupport.config(loops, 4)))) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var counted = new Counted();
            var handled = handle(listener, counted.wrap(pair[1]), "silent");
            assertNotNull(handled);
            SessionTestSupport.expire(loops, ListenerLimits.DEFAULT_FIRST_RECORD_TIMEOUT, handled);
            assertThrows(IOException.class, handled::awaitSetup);
            assertEquals(1, listener.stats().timedOut());
            counted.assertOnce(handled, "first record timeout");
        }
    }

    private static Handled handle(ZmuxListener listener, PipeIo io, String row) {
        try {
            return listener.adapter().handle(io, JoinHint.inBand(TestAddr.peer(row.replace(' ', '-'))));
        } catch (RuntimeException refused) {
            return null;
        }
    }

    private static void write(PipeIo io, byte[] bytes) throws Exception {
        var done = new CompletableFuture<Void>();
        io.writer().write(OutboundBatch.of(java.nio.ByteBuffer.wrap(bytes)), new PipeWriter.Completion() {
            @Override public void completed() { done.complete(null); }
            @Override public void failed(Throwable cause) { done.complete(null); }
        });
        done.get(30, TimeUnit.SECONDS);
    }

    /** Lock 7: closing the listener keeps accepted sessions and their live streams; it refuses new carriers. */
    @Test void listenerCloseKeepsLiveStreams() throws Exception {
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            try (var stream = fixture.client.openBi(Preamble.EMPTY)) {
                stream.write(new byte[] {1, 2});
                try (var peer = fixture.server.acceptBi()) {
                    byte[] head = new byte[2];
                    int got = 0;
                    while (got < 2) got += Math.max(0, peer.read(head, got, 2 - got));
                    assertArrayEquals(new byte[] {1, 2}, head);
                    fixture.listener.close();
                    stream.write(new byte[] {3, 4});
                    stream.finish();
                    peer.write(new byte[] {9});
                    peer.finish();
                    assertArrayEquals(new byte[] {3, 4}, peer.readToEnd(8));
                    assertArrayEquals(new byte[] {9}, stream.readToEnd(8));
                }
            }
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var counted = new Counted();
            var handled = handle(fixture.listener, counted.wrap(pair[1]), "after close");
            assertThrows(IOException.class, () -> fixture.client.addPipe(pair[0], PipeOptions.defaults()));
            if (handled != null) assertThrows(IOException.class, handled::awaitSetup);
            assertNull(fixture.server.error().orElse(null));
            assertEquals(1, fixture.server.pipes().size());
            fixture.server.observation().ping(WAIT);
        }
    }

    /** Every recovery draw takes the full nominal wait. */
    private static CarrierCache fullDrawCache(ClockDomain domain) {
        return new CarrierCache(CarrierCache.Config.DEFAULT, domain,
                () -> 1);
    }

    private static void failRecovery(CarrierCache cache, ManualClock clock) {
        try (var permit = cache.acquire("node", CarrierKind.QUIC, "", true, () -> 0, Long.MAX_VALUE).attempt()) {
            assertNotNull(permit);
            assertTrue(permit.start());
            permit.terminal(false, true, clock.now()).join();
        }
    }

    /**
     * Lock 2: ordinary cooling does not move the recovery cadence, and a snapshot does not carry it. The 1 s to 60 s
     * sequence and the reset on the last demand are locked by
     * {@code ControllerLifecycleTest.recoveryCadenceAdvancesAtEqualityAndDiscardsTheLastDemand}.
     */
    @Test void recoveryCadenceIsIndependentOfCoolingAndNotExported() {
        var clock = new ManualClock();
        var cache = fullDrawCache(clock.domain());
        var key = new CarrierCache.Key("node", CarrierKind.QUIC, "");
        cache.recoveryDemand(key, this, true);
        for (int seconds : new int[] {1, 2, 4}) {
            failRecovery(cache, clock);
            assertEquals(Duration.ofSeconds(seconds), cache.retryMetrics("node", CarrierKind.QUIC, "").recoveryNominal());
            clock.advance(Duration.ofSeconds(seconds));
        }
        failRecovery(cache, clock);
        var before = cache.retryMetrics("node", CarrierKind.QUIC, "");
        assertEquals(Duration.ofSeconds(8), before.recoveryNominal());
        long level = cache.score("node", CarrierKind.QUIC, "").cooldownLevel();

        // Ordinary cooling rises twice, by a failure report and by a short drop.
        cache.report("node", CarrierKind.QUIC, "", CarrierCache.Outcome.FAILED);
        cache.reportFault("node", CarrierKind.QUIC, "", CarrierCache.Outcome.SHORT_DROP,
                io.zmux.control.Ports.ACCESS.wallTime(clock.domain(), clock.now()), null, null);
        assertTrue(cache.score("node", CarrierKind.QUIC, "").cooldownLevel() > level);
        var after = cache.retryMetrics("node", CarrierKind.QUIC, "");
        assertEquals(before.recoveryNominal(), after.recoveryNominal());
        assertEquals(before.recoverySampled(), after.recoverySampled());
        assertEquals(before.recoveryRetryAt(), after.recoveryRetryAt());

        var imported = fullDrawCache(clock.domain());
        imported.importSnapshot(cache.export());
        imported.recoveryDemand(key, this, true);
        var restored = imported.retryMetrics("node", CarrierKind.QUIC, "");
        assertEquals(Duration.ZERO, restored.recoveryNominal());
        assertNull(restored.recoveryRetryAt());
        assertNull(imported.admission("node", CarrierKind.QUIC, "", true));
        failRecovery(imported, clock);
        assertEquals(Duration.ofSeconds(1), imported.retryMetrics("node", CarrierKind.QUIC, "").recoveryNominal());
    }

    /**
     * Lock 2: a controlled recovery opener's timeout is the least of the attempt timeout, the recovery batch's
     * deadline and the resume grace less one clock tick.
     */
    @Test void recoveryAttemptDeadlineIsTheLeastOfThree() throws Exception {
        assertEquals(Duration.ofSeconds(2), recoveryTimeout(Duration.ofSeconds(2), Duration.ofSeconds(10), false));
        assertEquals(Duration.ofSeconds(3).minusNanos(1), recoveryTimeout(Duration.ofSeconds(5), Duration.ofSeconds(3), false));
        assertEquals(Duration.ofSeconds(5).minusNanos(BootstrapRace.STAGGER_NANOS),
                recoveryTimeout(Duration.ofSeconds(5), Duration.ofMinutes(10), true));
    }

    /** The first recovery opener's timeout, or with {@code staggered} the alternate's that joins its batch later. */
    private static Duration recoveryTimeout(Duration attempt, Duration grace, boolean staggered) throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var requests = new java.util.concurrent.LinkedBlockingQueue<OpenRequest>();
        var hold = new CompletableFuture<Void>();
        CarrierOpener opener = request -> {
            requests.add(request);
            hold.join();
            return new CarrierOpener.Opened(List.of());
        };
        var layout = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
        var first = Candidate.builder("first", CarrierKind.STREAMING, opener).canStart(false).layout(layout).build();
        var second = Candidate.builder("second", CarrierKind.STREAMING, opener).tier(1).canStart(false).layout(layout).build();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                     .multipath(SessionTestSupport.paths(4).resumeTimeout(grace).build()).build());
             var controller = controller("deadline", List.of(first, second),
                     SessionController.Limits.DEFAULT.withAttemptTimeout(attempt), new CarrierCache(CarrierCache.Config.DEFAULT, domain), domain)) {
            fixture.client.pipes().getFirst().abort();
            SessionTestSupport.awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.NONE);
            var quota = SessionTarget.Quota.builder("repair").count(1).directions(Directions.BOTH).candidates(List.of(first.id(), second.id())).build();
            var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("repair", List.of(quota),
                    SessionTarget.Rotation.NONE, 1))).build();
            try (var control = controller.manage(fixture.client, target, ManageOptions.DEFAULT)) {
                try {
                    var request = requests.poll(30, TimeUnit.SECONDS);
                    assertNotNull(request);
                    assertEquals(Attempt.Cause.RECOVERY, request.cause());
                    if (!staggered) return request.timeout();
                    long stagger = clock.now() + BootstrapRace.STAGGER_NANOS;
                    clock.whenDueBy(stagger).get(30, TimeUnit.SECONDS);
                    clock.advance(Duration.ofNanos(BootstrapRace.STAGGER_NANOS));
                    var alternate = requests.poll(30, TimeUnit.SECONDS);
                    assertNotNull(alternate);
                    assertNotNull(control);
                    return alternate.timeout();
                } finally {
                    hold.complete(null);
                }
            }
        }
    }

    /**
     * Lock 5: a pending batch whose new member drops with every other carrier ends at once and the controller
     * redials for recovery with no clock advance. A replacement waits for stability after its confirmation; a
     * growth commits at its confirmation. The confirmed cases assert the observables that zmux-go
     * pending_batch_outage_test.go and zmux-rs tests/pending_outage.rs assert; the growth is also dropped while
     * its Join is unconfirmed.
     */
    @Test void anOutageEndsAPendingBatchWhoseMemberDropped() throws Exception {
        confirmedBatchOutage(false);
        confirmedBatchOutage(true);
        unconfirmedGrowthOutage();
    }

    /**
     * The bootstrap member "base" and a confirmed Join of "c" (a growth with a split layout, or a replacement of
     * base waiting for stability) drop together.
     */
    private static void confirmedBatchOutage(boolean growth) throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var dials = new java.util.concurrent.LinkedBlockingQueue<Long>();
        var bootstrap = MemoryPipe.pair(Framing.BYTE_STREAM);
        bootstrap[0] = bootstrap[0].withCarrier(CarrierKind.STREAMING);
        var events = new ControlEvents();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                     .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofHours(1)).steadyAttachments(4)
                             .stabilityHold(Duration.ofHours(1)).build()).hooks(Hooks.builder().tracer(events).build()).build(), bootstrap)) {
            events.session = fixture.client.id();
            var memory = SessionTestSupport.memoryOpener(fixture.listener, (attachment, carrier) -> carrier);
            CarrierOpener open = request -> {
                dials.add(clock.now());
                return memory.open(request);
            };
            var both = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
            var split = List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()),
                    new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()));
            var candidates = List.of(
                    // base ranks behind c, so recovery redials c whatever evidence scores them.
                    Candidate.builder("base", CarrierKind.STREAMING, open).tier(1).canStart(false).layout(both).build(),
                    Candidate.builder("c", CarrierKind.STREAMING, open).canStart(false).layout(growth ? split : both).build());
            var base = fixture.client.membership().capacity().members().getFirst().id();
            var member = SessionTarget.Quota.builder("member").count(1).directions(Directions.BOTH).candidates(List.of("c")).build();
            var quotas = growth ? List.of(SessionTarget.Quota.builder("base").count(1).directions(Directions.BOTH).candidates(List.of("base")).build(), member) : List.of(member);
            var drained = growth ? List.<SessionTarget.Replacement>of() : List.of(new SessionTarget.Replacement("replace", Set.of(base), 0, List.of()));
            var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("main", quotas, SessionTarget.Rotation.NONE, 1))).replace(drained).build();
            var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
            try (var controller = controller(growth ? "pending-growth" : "pending-replacement", candidates,
                    SessionController.Limits.DEFAULT, cache, domain);
                 var control = controller.manage(fixture.client, target, ManageOptions.builder().claim(new MemberClaim("base", List.of(PipeId.BOOTSTRAP))).build())) {
                converged(control, clock, growth ? SessionControl.Blocking.NONE : SessionControl.Blocking.STABILITY, 2, growth ? 3 : 2);
                assertEquals(List.of("TargetChanged", "BatchReserved #1", "AttemptStarted #1 " + (growth ? "GROWTH" : "REPLACE"),
                        "AttemptEnded #1 CONFIRMED"), events.take(4));
                dials.clear();
                long outage = clock.now();
                abortAll(fixture.client);
                // No clock advance: the recovery dial follows the outage directly.
                assertEquals(outage, dials.poll(30, TimeUnit.SECONDS));
                if (growth) {
                    assertEquals(List.of("BatchReserved #2", "AttemptStarted #2 RECOVERY", "AttemptEnded #2 CONFIRMED",
                            "BatchReserved #3", "AttemptStarted #3 GROWTH", "AttemptEnded #3 CONFIRMED"), events.take(6));
                    // Converge after the trace: the outage can briefly show two complete members before the drop is seen.
                    converged(control, clock, SessionControl.Blocking.NONE, 2, 3);
                    assertEquals(List.of("c", "base"), control.snapshot().capacity().members().stream()
                            .map(CapacitySnapshot.Member::candidate).toList());
                } else {
                    assertEquals(List.of("BatchRolledBack #1", "BatchReserved #2", "AttemptStarted #2 RECOVERY",
                            "AttemptEnded #2 CONFIRMED"), events.take(4));
                    converged(control, clock, SessionControl.Blocking.NONE, 1, 1);
                    assertEquals(List.of("c"), control.snapshot().capacity().members().stream()
                            .map(CapacitySnapshot.Member::candidate).toList());
                }
            }
        }
    }

    /**
     * The controller events of one session as its tracer sees every occurrence (the event stream merges them by
     * key), batches numbered by first appearance.
     */
    private static final class ControlEvents implements Tracer {
        private final Map<Long, Integer> batches = new java.util.HashMap<>();
        private final java.util.concurrent.BlockingQueue<String> seen = new java.util.concurrent.LinkedBlockingQueue<>();
        private volatile SessionId session;

        @Override public void event(SessionId id, SessionEvent event) {
            if (!id.equals(session)) return;
            switch (event) {
                case SessionEvent.TargetChanged ignored -> seen.add("TargetChanged");
                case SessionEvent.BatchReserved e -> seen.add("BatchReserved #" + batch(e.batch()));
                case SessionEvent.BatchRolledBack e -> seen.add("BatchRolledBack #" + batch(e.batch()));
                case SessionEvent.DrainCommitted e -> seen.add("DrainCommitted #" + batch(e.batch()));
                case SessionEvent.AttemptStarted e -> seen.add("AttemptStarted #" + batch(e.batch()) + " " + e.attempt().cause());
                case SessionEvent.AttemptEnded e -> seen.add("AttemptEnded #" + batch(e.batch()) + " " + e.attempt().disposition());
                default -> { }
            }
        }

        /** The next {@code count} events, waiting only for their delivery to the tracer. */
        List<String> take(int count) throws InterruptedException {
            var out = new java.util.ArrayList<String>();
            while (out.size() < count) {
                var next = seen.poll(30, TimeUnit.SECONDS);
                if (next == null) break;
                out.add(next);
            }
            return out;
        }

        private synchronized int batch(long id) {
            return batches.computeIfAbsent(id, ignored -> batches.size() + 1);
        }
    }

    /**
     * Waits until the controller converges with {@code blocked}, letting the clock pass only the peer's delayed
     * ACKs a Join's confirmation waits for, then checks its counts.
     */
    private static void converged(SessionControl control, ManualClock clock, SessionControl.Blocking blocked,
                                  int members, int local) throws Exception {
        var view = control.snapshot();
        while (view.blocked() != blocked || (!view.attempts().isEmpty() && blocked == SessionControl.Blocking.NONE)
                || view.capacity().members().size() != members
                || !view.capacity().members().stream().allMatch(CapacitySnapshot.Member::complete)) {
            SessionTestSupport.awaitSnapshotOrAck(clock, control, view);
            view = control.snapshot();
        }
        var capacity = view.capacity();
        assertEquals(List.of(local, 0, 0), List.of(capacity.localAttachments(), capacity.reserved(), capacity.pendingPeerJoins()),
                "local, reserved, pending peer joins");
        assertEquals(Directions.BOTH, capacity.covered());
    }

    /**
     * Aborts every pipe of the session in one owner-loop task, so the controller observes the whole outage at once and
     * never an intermediate state (zmux-go abortAllPipes). Aborting the pipes one by one lets the controller see a
     * member that lost one pipe while another member still carries both directions: that is no outage, and it rightly
     * starts a REPLACE of the degraded member instead of the recovery this lock is about.
     */
    private static void abortAll(ZmuxSession session) throws Exception {
        var ids = session.pipes().stream().map(pipe -> pipe.id().value()).toList();
        var done = new CompletableFuture<Void>();
        assertTrue(io.zmux.control.Ports.ACCESS.driver(session).post(() -> {
            for (long id : ids) {
                try { io.zmux.control.Ports.ACCESS.driver(session).core().removePipe(id, false); } catch (io.zmux.internal.core.CoreException gone) { /* Already retired. */ }
            }
            done.complete(null);
        }));
        done.get(30, TimeUnit.SECONDS);
        // No wait for the empty capacity: recovery follows at once and can replace it before a waiter looks.
    }

    /** A growth whose Join is still unconfirmed when its carrier drops with every other one. */
    private static void unconfirmedGrowthOutage() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var dials = new java.util.concurrent.LinkedBlockingQueue<Attempt.Cause>();
        var held = new CompletableFuture<PipeIo>();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                     .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofHours(1)).steadyAttachments(4)
                             .stabilityHold(Duration.ofMinutes(1)).build()).build())) {
            var memory = SessionTestSupport.memoryOpener(fixture.listener, (attachment, carrier) -> carrier);
            var candidate = Candidate.builder("repair", CarrierKind.STREAMING, request -> {
                        dials.add(request.cause());
                        if (request.cause() != Attempt.Cause.GROWTH) return memory.open(request);
                        // The growth's Join stays unconfirmed: the listener never sees its carrier.
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        held.complete(pair[1]);
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    }).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
            var quota = SessionTarget.Quota.builder("member").count(2).directions(Directions.BOTH).candidates(List.of(candidate.id())).build();
            var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("main", List.of(quota),
                    SessionTarget.Rotation.NONE, 1))).build();
            var bootstrap = fixture.client.pipes().getFirst();
            try (var controller = controller("pending-outage", List.of(candidate), SessionController.Limits.DEFAULT,
                    new CarrierCache(CarrierCache.Config.DEFAULT, domain), domain);
                 var control = controller.manage(fixture.client, target, ManageOptions.DEFAULT)) {
                assertEquals(Attempt.Cause.GROWTH, dials.poll(30, TimeUnit.SECONDS));
                SessionTestSupport.observe(control, view -> !view.attempts().isEmpty()
                        && view.blocked() == SessionControl.Blocking.CONFIRMATION);
                // CONFIRMATION is published when the opener starts. Wait for the local attachment to be installed.
                var pending = SessionTestSupport.awaitCapacity(fixture.client, capacity -> capacity.members().stream()
                        .anyMatch(member -> candidate.id().equals(member.candidate())));
                assertEquals(2, pending.members().size());
                assertEquals(Directions.BOTH, pending.covered());
                var growth = pending.members().stream().filter(member -> candidate.id().equals(member.candidate()))
                        .findFirst().orElseThrow();
                assertFalse(growth.complete());
                assertEquals(Directions.NONE, growth.covered());
                assertEquals(1, growth.paths().size());
                assertFalse(growth.paths().getFirst().health().peerAttached());

                var peer = held.get(30, TimeUnit.SECONDS);
                long outage = clock.now();
                bootstrap.abort();
                peer.writer().abort(new IOException("dropped"));
                assertEquals(Attempt.Cause.RECOVERY, dials.poll(30, TimeUnit.SECONDS), "growth");
                assertEquals(outage, clock.now());
            }
        }
    }

    /** Cover on every timer: the bootstrap pipe and every later one run different machines on one balance. */
    private static io.zmux.shaping.ShaperFactory coverEverySecond() {
        return pipe -> {
            int pad = pipe.id().equals(PipeId.BOOTSTRAP) ? 19 : 37;
            return new io.zmux.shaping.Shaper() {
                private long id;
                @Override public Set<io.zmux.shaping.Capability> capabilities() { return Set.of(io.zmux.shaping.Capability.OUTBOUND); }

                @Override public void onEvent(io.zmux.shaping.Event event, io.zmux.shaping.Effects effects) {
                    switch (event.kind()) {
                        case START, INJECTION_ACCEPTED, INJECTION_REJECTED -> effects.wake(event.nowNanos() + 1_000_000_000L);
                        case TIMER -> effects.inject(++id, event.nowNanos(), pad);
                        default -> { }
                    }
                }
            };
        };
    }

    /**
     * Joins a member while the session clock stands still but for the peer's delayed ACKs: each round advances
     * the clock by the ACK delay once the peer armed that timer.
     */
    private static void join(SessionTestSupport.Fixture fixture, ManualClock clock, String name) throws Exception {
        var adding = CompletableFuture.runAsync(() -> {
            try {
                SessionTestSupport.add(fixture, new MemberSpec(name, List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))));
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        });
        Duration ackDelay = Duration.ofNanos(ManualClock.ACK_DELAY_NANOS);
        long deadline = Watchdog.deadline();
        SessionTestSupport.awaitWithAcks(clock, ackDelay, adding, ready ->
                ready.get(Watchdog.remaining(deadline, "adding the member", () -> clock), TimeUnit.NANOSECONDS));
        adding.get(Watchdog.DURATION.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Lock 1: the cover account is the session's, not a pipe's. A Join, losing the bootstrap pipe, suspension and
     * Resume, and re-installing the policy with a larger initial never re-grant it, and two different machines draw
     * on one balance: with no per-MB refill, what it credited stays initial + perSec * t through every step, and
     * all of it is left, reserved or consumed.
     * Cover injections are what spend.
     */
    @Test void theShapingBudgetIsContinuousAcrossThePipeLifecycle() throws Exception {
        long initial = 100_000, perSec = 1_000;
        var clock = new ManualClock();
        var domain = clock.domain();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                     .timeouts(Timeouts.builder().noMaxIdleTimeout().build())
                     .scheduling(Scheduling.builder().liveness(Liveness.builder().noKeepAlivePeriod()
                             // Delayed ACKs wait for the clock: no pipe may turn suspect while it waits.
                             .suspectFloor(Duration.ofHours(1)).noDeadTimeout().noProbeInterval().build()).build()).multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(1)).build()).build())) {
            var client = fixture.client;
            java.util.function.LongFunction<java.util.function.Supplier<io.zmux.shaping.ShapingBudget>> budget = start ->
                    () -> io.zmux.TestBudgets.cover(1L << 40, start, 0, perSec);
            long origin = clock.now();
            long[] spent = {0};
            java.util.function.BiConsumer<String, Boolean> check = (step, spends) -> {
                try {
                    if (spends) {
                        clock.advance(Duration.ofSeconds(1));
                        SessionTestSupport.await(client, () -> io.zmux.TestBudgets.account(client.shaping().stats(), "cover").consumedBytes() > spent[0]);
                    }
                    // Every reading lies on a whole millisecond: perSec * t has no fraction.
                    long earned = (clock.now() - origin) * perSec / 1_000_000_000L;
                    // The readings are the loop's last round: a turn of the owner publishes the current clock's.
                    SessionTestSupport.await(client, () -> {
                        client.shaping().meters();
                        return io.zmux.TestBudgets.account(client.shaping().stats(), "cover").creditedBytes() >= initial + earned;
                    });
                    var m = io.zmux.TestBudgets.account(client.shaping().stats(), "cover");
                    assertEquals(initial + earned, m.creditedBytes(), step + ": " + m);
                    // Cover in flight holds its bytes as a reservation until the carrier proves them.
                    assertEquals(m.creditedBytes(), m.left().orElseThrow() + m.reservedBytes() + m.consumedBytes()
                            + m.unresolvedBytes() + m.voidBytes(), step + ": " + m);
                    spent[0] = m.consumedBytes();
                } catch (Exception e) {
                    throw new AssertionError(step, e);
                }
            };
            client.shaping().setShaper(coverEverySecond(), budget.apply(initial));
            // A pipe's machine starts with its first record under the factory.
            client.observation().ping(WAIT);
            check.accept("installed", false);
            check.accept("bootstrap cover", true);
            join(fixture, clock, "joined");
            client.observation().ping(WAIT);
            check.accept("join", false);
            check.accept("cover over both machines", true);
            check.accept("cover over both machines again", true);
            var bootstrap = client.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow();
            bootstrap.abort();
            SessionTestSupport.await(client, () -> SessionTestSupport.isInactive(bootstrap));
            check.accept("bootstrap pipe closed", false);
            check.accept("cover on the joined pipe", true);
            for (var pipe : client.pipes()) pipe.abort();
            SessionTestSupport.awaitCapacity(client, capacity -> capacity.covered() == Directions.NONE);
            assertTrue(io.zmux.control.Ports.ACCESS.driver(client).info().suspended(), "losing every pipe did not suspend the session");
            clock.advance(Duration.ofSeconds(3));
            check.accept("suspended", false);
            join(fixture, clock, "resumed");
            assertFalse(io.zmux.control.Ports.ACCESS.driver(client).info().suspended(), "the session did not resume");
            client.observation().ping(WAIT);
            check.accept("resumed", false);
            check.accept("cover after resume", true);
            long before = io.zmux.TestBudgets.left(client.shaping().stats(), "cover");
            client.shaping().setShaper(coverEverySecond(), budget.apply(4 * initial));
            assertTrue(io.zmux.TestBudgets.left(client.shaping().stats(), "cover") <= before, "setShaper re-granted the budget");
            check.accept("policy re-installed", false);
        }
    }
}
