package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ChangeRequest;
import io.zmux.Chunk;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.Hooks;
import io.zmux.ListenerConfig;
import io.zmux.PipeOptions;
import io.zmux.PipeRefusedException;
import io.zmux.SessionEvent;
import io.zmux.SessionId;
import io.zmux.SessionTestSupport;
import io.zmux.Tracer;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxListener;
import io.zmux.ZmuxSession;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.core.Time;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.spi.AdapterPorts;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReferenceArray;
import org.junit.jupiter.api.Test;

class ControllerDomainTest {
    private static Candidate candidate(String id) {
        return Candidate.builder(id, CarrierKind.STREAMING, request -> { throw new AssertionError("unexpected opener"); }).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
    }

    @Test void refusingAnAdditionalMemberReturnsItsLeaseBeforeTheChangeEnds() throws Exception {
        var first = candidate("first");
        var denied = candidate("denied");
        var options = SessionController.Options.builder("member-launch", List.of(first, denied)).build();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).multipath(SessionTestSupport.paths(3).topology(Map.of(denied.id(), Directions.NONE)).build()).build());
             var controller = new SessionController(options)) {
            var owner = controller.new Owner();
            var snapshot = fixture.client.membership().capacity();
            var request = ChangeRequest.builder(snapshot.policyRevision(), snapshot.observed(), Duration.ofSeconds(30)).add(List.of(first.member(), denied.member())).build();
            try (var change = Transaction.begin(fixture.client, request, owner, first, false, () -> 0, null, null).change()) {
                assertNotNull(change);
                var reserved = owner.occupancy();
                assertThrows(PipeRefusedException.class, () -> change.startControllerMember(1, denied.opener().orElseThrow(),
                        Directions.BOTH, Attempt.Cause.GROWTH, denied, () -> 0));
                assertEquals(reserved, owner.occupancy());
            }
        }
    }

    @Test void aCarrierTheMemoryBudgetCannotFundIsARefusedJoin() throws Exception {
        var budget = io.zmux.MemoryBudget.unlimited();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).memoryBudget(budget).build(),
                     SessionTestSupport.config(loops, 3), io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM))) {
            var opener = SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> { budget.setLimit(0); return io; });
            var candidate = Candidate.builder("unfunded", CarrierKind.STREAMING, opener).build();
            var snapshot = fixture.client.membership().capacity();
            var request = ChangeRequest.builder(snapshot.policyRevision(), snapshot.observed(), Duration.ofSeconds(30)).add(List.of(candidate.member())).build();
            try (var controller = new SessionController(SessionController.Options.builder("unfunded", List.of(candidate)).build());
                 var change = Transaction.begin(fixture.client, request, controller.new Owner(), candidate, false, () -> 0, null, null).change()) {
                var result = change.startControllerMember(0, opener, null, Attempt.Cause.GROWTH).completion().get(20, TimeUnit.SECONDS);
                assertInstanceOf(io.zmux.MemoryBudgetException.class, result.error());
                assertEquals(Attempt.Disposition.JOIN_REFUSED, result.disposition());
            } finally {
                budget.setLimit(Long.MAX_VALUE);
            }
        }
    }

    /**
     * An owner blocked by its own retry stays queued, counting toward the pending bound, and keeps its place on its
     * next acquisition: a new owner beyond the bound is refused meanwhile.
     */
    @Test void aSelfBlockedOwnerKeepsCountingTowardThePendingBound() throws Exception {
        var x = candidate("x");
        var options = SessionController.Options.builder("self-blocked", List.of(x))
                .limits(new SessionController.Limits(1, 0, 0, Duration.ofSeconds(10))).build();
        try (var controller = new SessionController(options)) {
            var blocked = controller.new Owner();
            long later = controller.clock().now() + Duration.ofHours(1).toNanos();
            var first = blocked.acquire(x, false, 1, false, () -> later, Time.NEVER);
            assertEquals(SessionControl.Blocking.DIAL_AFTER, first.blocked());
            assertEquals(1, controller.pendingOwners(), "the blocked owner left the queue");
            assertThrows(SessionController.QueueFullException.class, controller.new Owner()::enqueue);
            assertEquals(SessionControl.Blocking.DIAL_AFTER, blocked.acquire(x, false, 1, false, () -> later, Time.NEVER).blocked(),
                    "a blocked owner coming back is no new pending owner");
        }
    }

    /** The attempt limit: zero selects the 10 s default, beyond the maximum join deadline is a configuration error. */
    @Test void theAttemptTimeoutDefaultsAtZeroAndStaysWithinTheJoinDeadline() {
        assertEquals(Duration.ofSeconds(10), SessionController.Limits.DEFAULT.withAttemptTimeout(Duration.ZERO).attemptTimeout());
        assertEquals(ZmuxConfig.MAX_JOIN_TIMEOUT,
                SessionController.Limits.DEFAULT.withAttemptTimeout(ZmuxConfig.MAX_JOIN_TIMEOUT).attemptTimeout());
        assertThrows(IllegalArgumentException.class,
                () -> SessionController.Limits.DEFAULT.withAttemptTimeout(ZmuxConfig.MAX_JOIN_TIMEOUT.plusNanos(1)));
    }

    /** The blocking reasons are the contract's closed set, each with its stable name. */
    @Test void blockingReasonsAreTheClosedSet() {
        var names = new java.util.TreeSet<String>();
        for (var b : SessionControl.Blocking.values()) if (b != SessionControl.Blocking.NONE) names.add(b.reason().orElseThrow());
        assertTrue(SessionControl.Blocking.NONE.reason().isEmpty());
        assertEquals(new java.util.TreeSet<>(List.of("blocked_capacity", "blocked_execution", "blocked_cleanup", "queue_full",
                "no_join_capacity", "unauthorized", "no_eligible_candidate", "candidate_avoided", "recovery_wait", "cooling",
                "peer_retry", "refusal_backoff", "dial_after",
                "in_flight", "confirmation", "stability", "coverage", "epoch", "stale_target", "stale_decision", "deadline",
                "owner_closed")), names);
    }

    @Test void defaultsAndQueueBoundary() throws Exception {
        var options = SessionController.Options.builder("domain-queue", List.of()).build();
        assertEquals(64, options.limits().maximumPendingOwners());
        assertEquals(4, options.limits().maximumOpeners());
        assertEquals(8, options.limits().maximumCleanupAttachments());
        assertEquals(Duration.ofSeconds(10), options.limits().attemptTimeout());
        assertEquals(250_000_000, BootstrapRace.STAGGER_NANOS);
        try (var controller = new SessionController(options)) {
            var owners = new ArrayList<SessionController.Owner>();
            for (int i = 0; i < 64; i++) {
                var owner = controller.new Owner();
                owner.enqueue();
                owners.add(owner);
            }
            owners.getFirst().enqueue();
            assertThrows(SessionController.QueueFullException.class,
                    () -> controller.open(ZmuxConfig.builder().build(), SessionTarget.builder(0).build()));
            owners.getFirst().withdraw();
            controller.new Owner().enqueue();
            assertThrows(SessionController.QueueFullException.class, owners.getFirst()::enqueue);
        }
    }

    @Test void aQueuedSessionRunsBeforeTheNextReadyPoolInThePreviousSession() throws Exception {
        try (var loops = EventLoops.create(2);
             var a = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 6));
             var b = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 6))) {
            var starts = new java.util.concurrent.LinkedBlockingQueue<String>();
            var busy = candidate("busy");
            var candidates = List.of(busy, recordingCandidate("p", a, starts), recordingCandidate("q", a, starts),
                    recordingCandidate("r", b, starts));
            var options = SessionController.Options.builder("domain-pool-rotation", candidates).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1)).build();
            try (var controller = new SessionController(options);
                 var occupying = controller.new Owner().acquire(busy, false, 1, false, () -> 0, Long.MAX_VALUE).lease();
                 var aControl = controller.manage(a.client, SessionTarget.builder(1).groups(List.of(group("p", 2), group("q", 1))).build(), ManageOptions.DEFAULT)) {
                SessionTestSupport.observe(aControl, state -> state.blocked() == SessionControl.Blocking.BLOCKED_EXECUTION);
                try (var bControl = controller.manage(b.client, SessionTarget.builder(1).groups(List.of(group("r", 1))).build(), ManageOptions.DEFAULT)) {
                    SessionTestSupport.observe(bControl, state -> state.blocked() == SessionControl.Blocking.BLOCKED_EXECUTION);
                    occupying.hostReturned();
                    for (String id : List.of("p", "r", "q", "p")) {
                        assertEquals(id, starts.poll(5, java.util.concurrent.TimeUnit.SECONDS));
                    }
                }
            }
        }
    }

    private static Candidate recordingCandidate(String id, SessionTestSupport.Fixture fixture,
                                                                  java.util.concurrent.BlockingQueue<String> starts) {
        var opener = SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io);
        return Candidate.builder(id, CarrierKind.STREAMING, request -> {
                    starts.add(id);
                    return opener.open(request);
                }).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
    }

    private static SessionTarget.Group group(String id, int count) {
        return new SessionTarget.Group(id, List.of(SessionTarget.Quota.builder("coverage").count(count).directions(Directions.BOTH).candidates(List.of(id)).build()), SessionTarget.Rotation.NONE, 1);
    }

    @Test void openKeepsThePendingPlaceUntilTheSessionInheritsIt() throws Exception {
        var trace = new BootstrapTrace();
        try (var loops = EventLoops.create(2)) {
            var config = SessionTestSupport.configBuilder(loops, 4).hooks(Hooks.builder().tracer(trace).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(config))) {
                var entered = new CompletableFuture<Void>();
                var release = new CompletableFuture<Void>();
                var bootstrap = new io.zmux.internal.MemoryBootstrap();
                var c = Candidate.builder("bootstrap", CarrierKind.STREAMING, request -> {
                            trace.mark(BootstrapStage.OPENER_ENTERED);
                            entered.complete(null);
                            release.join();
                            var io = trace.observe(bootstrap.client(), BootstrapStage.CLIENT_FIRST_RECORD_SENT,
                                    BootstrapStage.CLIENT_FIRST_RECORD_RECEIVED);
                            var opened = new CarrierOpener.Opened(List.of(io));
                            trace.mark(BootstrapStage.OPENER_RETURNED);
                            return opened;
                        }).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
                var limits = new SessionController.Limits(1, 1, 1, Duration.ofSeconds(10));
                var options = SessionController.Options.builder("bootstrap-pending-place", List.of(c)).limits(limits).build();
                try (var controller = new SessionController(options)) {
                    var opening = new FutureTask<>(() -> {
                        var opened = controller.open(config, SessionTarget.builder(0).build());
                        trace.mark(BootstrapStage.OPEN_RETURNED);
                        return opened;
                    });
                    Thread.ofVirtual().start(opening);
                    try {
                        trace.await(entered, "opener entry");
                        assertThrows(SessionController.QueueFullException.class, () -> controller.new Owner().enqueue());
                    } finally {
                        trace.mark(BootstrapStage.OPENER_RELEASED);
                        release.complete(null);
                    }
                    trace.await(bootstrap.firstRecord, "client first write");
                    assertThrows(TimeoutException.class, () -> opening.get(0, TimeUnit.NANOSECONDS),
                            () -> "the listener has not delivered its first record. " + trace);
                    assertThrows(SessionController.QueueFullException.class, () -> controller.new Owner().enqueue());
                    trace.mark(BootstrapStage.LISTENER_ADMIT_CALLED);
                    bootstrap.admit(listener, io -> trace.observe(io, BootstrapStage.SERVER_FIRST_RECORD_SENT,
                            BootstrapStage.SERVER_FIRST_RECORD_RECEIVED));
                    var result = trace.await(opening, "controller.open");
                    try (var client = result.session(); var control = result.control().orElseThrow();
                         var peer = trace.accept(listener)) {
                        assertNotNull(control);
                        assertNotNull(client);
                        assertNotNull(peer);
                    }
                }
            }
        }
    }

    private enum BootstrapStage {
        OPENER_ENTERED, OPENER_RELEASED, OPENER_RETURNED, CLIENT_FIRST_RECORD_SENT, LISTENER_ADMIT_CALLED,
        SERVER_FIRST_RECORD_RECEIVED, SERVER_FIRST_RECORD_SENT, CLIENT_FIRST_RECORD_RECEIVED,
        INITIAL_BINDING_EVENT_OBSERVED, OPEN_RETURNED
    }

    private static final class BootstrapTrace implements Tracer {
        private final long start = System.nanoTime();
        private final AtomicReferenceArray<Long> times = new AtomicReferenceArray<>(BootstrapStage.values().length);

        void mark(BootstrapStage stage) {
            times.compareAndSet(stage.ordinal(), null, System.nanoTime() - start);
        }

        @Override public void event(SessionId session, SessionEvent event) {
            // The initial TargetChanged is emitted after installation and delivered asynchronously.
            if (event instanceof SessionEvent.TargetChanged target && target.initial())
                mark(BootstrapStage.INITIAL_BINDING_EVENT_OBSERVED);
        }

        <T> T await(Future<T> future, String stage) throws InterruptedException {
            try {
                return future.get(5, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                return fail("Timed out waiting for " + stage + ". " + this, timeout);
            } catch (ExecutionException failed) {
                return fail("Failed while waiting for " + stage + ". " + this, failed.getCause());
            }
        }

        ZmuxSession accept(ZmuxListener listener) throws IOException {
            try {
                return listener.accept(Duration.ofSeconds(5));
            } catch (SocketTimeoutException timeout) {
                return fail("Timed out waiting for listener.accept. " + this, timeout);
            }
        }

        PipeIo observe(PipeIo io, BootstrapStage sent, BootstrapStage received) {
            PipeReader reader = new PipeReader() {
                @Override public void start(Sink sink) {
                    io.reader().start(new Sink() {
                        @Override public void onChunk(Chunk chunk, Runnable consumed) {
                            mark(received);
                            sink.onChunk(chunk, consumed);
                        }

                        @Override public void onEnd() { sink.onEnd(); }
                        @Override public void onError(Throwable cause) { sink.onError(cause); }
                    });
                }

                @Override public void close() { io.reader().close(); }
            };
            class Writer implements PipeWriter, AdapterPorts.ReleasingHalf {
                @Override public void write(OutboundBatch batch, Completion done) {
                    mark(sent);
                    io.writer().write(batch, done);
                }

                @Override public void close() { io.writer().close(); }
                @Override public void abort(Throwable cause) { io.writer().abort(cause); }
                @Override public CompletionStage<Void> released() {
                    return ((AdapterPorts.ReleasingHalf) io.writer()).released();
                }
            }
            return io.withHalves(reader, new Writer());
        }

        @Override public String toString() {
            var stages = new StringJoiner(", ", "Bootstrap stages [", "]");
            for (BootstrapStage stage : BootstrapStage.values()) {
                Long elapsed = times.get(stage.ordinal());
                stages.add(stage + "=" + (elapsed == null ? "not recorded" : "+" + TimeUnit.NANOSECONDS.toMicros(elapsed) + " us"));
            }
            return stages.toString();
        }
    }

    @Test void bootstrapDiscardKeepsCleanupUntilTheAdapterReleases() throws Exception {
        class DeferredClose implements PipeWriter, AdapterPorts.ReleasingHalf {
            final CompletableFuture<Void> closed = new CompletableFuture<>();
            final CompletableFuture<Void> released = new CompletableFuture<>();
            @Override public void write(OutboundBatch batch, Completion done) { throw new AssertionError("unusable carrier"); }
            @Override public void close() { closed.complete(null); }
            @Override public CompletableFuture<Void> released() { return released; }
        }
        var writer = new DeferredClose();
        var c = Candidate.builder("bootstrap", CarrierKind.STREAMING, request -> new CarrierOpener.Opened(List.of(PipeIo.of(PipeIo.NO_READER, writer)))).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
        var limits = new SessionController.Limits(0, 0, 1, Duration.ofSeconds(10));
        var options = SessionController.Options.builder("bootstrap-discards-asynchronously", List.of(c)).limits(limits).build();
        try (var loops = EventLoops.create(1); var controller = new SessionController(options)) {
            var config = SessionTestSupport.config(loops, 4);
            assertThrows(java.io.IOException.class, () -> controller.open(config, SessionTarget.builder(0).build()));
            writer.closed.get(5, TimeUnit.SECONDS);
            var other = controller.new Owner();
            CompletableFuture<Void> hasRoom;
            try {
                assertEquals(SessionControl.Blocking.BLOCKED_CLEANUP, other.acquire(null, false, 1, false, () -> 0, Long.MAX_VALUE).blocked());
                hasRoom = controller.changes().after(controller.changes().version());
            } finally {
                writer.released.complete(null);
            }
            hasRoom.get(5, TimeUnit.SECONDS);
            try (var cleanup = other.acquire(null, false, 1, false, () -> 0, Long.MAX_VALUE).lease()) {
                assertNotNull(cleanup);
            }
        }
    }

    @Test void configuredOpenerLimitCanExceedFour() {
        var candidates = java.util.stream.IntStream.range(0, 6).mapToObj(i -> candidate("opener-" + i)).toList();
        var options = SessionController.Options.builder("domain-configurable", candidates).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(5)).build();
        assertThrows(IllegalArgumentException.class, () -> SessionController.Limits.DEFAULT.withMaximumOpeners(-1));
        assertEquals(SessionController.Limits.DEFAULT, new SessionController.Limits(0, 0, 0,
                SessionController.Limits.DEFAULT.attemptTimeout()));
        try (var controller = new SessionController(options)) {
            var leases = new ArrayList<SessionController.Lease>();
            try {
                for (int i = 0; i < 5; i++) {
                    var admission = controller.new Owner().acquire(candidates.get(i), false, 1, false, () -> 0, Long.MAX_VALUE);
                    assertNotNull(admission.lease());
                    leases.add(admission.lease());
                }
                var last = controller.new Owner();
                assertEquals(SessionControl.Blocking.BLOCKED_EXECUTION, last.acquire(candidates.getLast(), false, 1, false, () -> 0, Long.MAX_VALUE).blocked());
                leases.getFirst().hostReturned();
                var next = last.acquire(candidates.getLast(), false, 1, false, () -> 0, Long.MAX_VALUE);
                assertNotNull(next.lease());
                leases.add(next.lease());
            } finally { leases.forEach(SessionController.Lease::close); }
        }
    }

    @Test void splitDemandAccumulatesCleanupAndKeepsExecutionIndependent() {
        var split = candidate("split");
        var single = candidate("single");
        var options = SessionController.Options.builder("domain-cleanup", List.of(split, single)).build();
        try (var controller = new SessionController(options);
             var retiring = controller.new Owner().acquire(null, false, 8, false, () -> 0, Long.MAX_VALUE).lease()) {
            var first = controller.new Owner();
            var second = controller.new Owner();
            first.enqueue();
            second.enqueue();
            assertEquals(SessionControl.Blocking.BLOCKED_CLEANUP, first.acquire(split, false, 2, false, () -> 0, Long.MAX_VALUE).blocked());
            retiring.cleanup.releaseOne();
            assertEquals(SessionControl.Blocking.BLOCKED_CLEANUP, second.acquire(single, false, 1, false, () -> 0, Long.MAX_VALUE).blocked());
            retiring.cleanup.releaseOne();
            try (var active = first.acquire(split, false, 2, false, () -> 0, Long.MAX_VALUE).lease()) {
                assertNotNull(active);
                active.hostReturned();
                active.finished();
                assertEquals(SessionControl.Blocking.BLOCKED_CLEANUP, second.acquire(single, false, 1, false, () -> 0, Long.MAX_VALUE).blocked());
                active.cleanup.releaseOne();
                try (var admitted = second.acquire(single, false, 1, false, () -> 0, Long.MAX_VALUE).lease()) {
                    assertNotNull(admitted);
                }
            }
        }
    }

    @Test void waitingOpenerKeepsItsCleanupClass() {
        var occupied = candidate("occupied");
        var waiting = candidate("waiting");
        var defaults = SessionController.Limits.DEFAULT.withMaximumOpeners(1);
        var options = SessionController.Options.builder("domain-waiting-opener", List.of(occupied, waiting)).limits(defaults).build();
        try (var controller = new SessionController(options);
             var host = controller.new Owner().acquire(occupied, false, 1, false, () -> 0, Long.MAX_VALUE).lease()) {
            var first = controller.new Owner();
            var later = controller.new Owner();
            assertEquals(SessionControl.Blocking.BLOCKED_EXECUTION, first.acquire(waiting, false, 1, false, () -> 0, Long.MAX_VALUE).blocked());
            assertEquals(SessionControl.Blocking.BLOCKED_CLEANUP, later.acquire(null, false, 1, false, () -> 0, Long.MAX_VALUE).blocked());
            host.hostReturned();
            try (var granted = first.acquire(waiting, false, 1, false, () -> 0, Long.MAX_VALUE).lease();
                 var cleanup = later.acquire(null, false, 1, false, () -> 0, Long.MAX_VALUE).lease()) {
                assertNotNull(granted);
                assertNotNull(cleanup);
            }
        }
    }
}
