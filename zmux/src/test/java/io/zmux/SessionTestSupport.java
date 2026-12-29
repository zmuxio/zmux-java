package io.zmux;

import io.zmux.internal.MemoryBootstrap;

import io.zmux.control.ControlTestAccess;
import io.zmux.control.SessionControl;
import io.zmux.control.SessionTarget;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.adapter.Upgrade;
import io.zmux.testutil.Watchdog;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Shared session fixtures for tests in the root and controller packages. */
public final class SessionTestSupport {
    private SessionTestSupport() {}

    /** A simulated upgrade, with no independent write unless the test supplies one. */
    record TestUpgrade(Supplier<CompletionStage<?>> step, CompletionStage<?> released) implements Upgrade {
        TestUpgrade(Supplier<CompletionStage<?>> step) { this(step, CompletableFuture.completedFuture(null)); }
        @Override public CompletionStage<?> open() { return step.get(); }
    }

    @FunctionalInterface public interface Checked { boolean get() throws Exception; }

    /** Consumes events through the requested type, using the caller's wait for each event. */
    public static <T extends SessionEvent> T awaitEvent(Class<T> type, Callable<SessionEvent> next) throws Exception {
        for (;;) {
            var event = next.call();
            if (type.isInstance(event)) return type.cast(event);
        }
    }

    /** Waits for the condition, which is checked again after every round of the session's owner, within the watchdog. */
    public static void await(ZmuxSession session, Checked condition) throws Exception {
        await(session, () -> "", condition);
    }

    /** {@link #await(ZmuxSession, Checked)}; a timeout also reports {@code extra}, such as the host clock. */
    public static void await(ZmuxSession session, Supplier<?> extra, Checked condition) throws Exception {
        await(condition, session.driver.loop()::observeRoundsForTests, () -> {
            try { return session.membership().capacity() + " " + extra.get(); } catch (Exception e) { return e; }
        });
    }

    public static void await(EventLoops loops, Checked condition) throws Exception {
        await(condition, loops.group()::observeRoundsForTests, () -> "no session given");
    }

    /**
     * The condition may itself take a turn of the owner, which publishes a round: the rounds only wake the check, and
     * the watchdog alone ends the wait.
     */
    private static void await(Checked condition, Function<Runnable, Runnable> subscribe, Supplier<?> state) throws Exception {
        // Coalesce completed rounds. Registration itself also ends in a round notification.
        var published = new ArrayBlockingQueue<Boolean>(1);
        Runnable unsubscribe = subscribe.apply(() -> published.offer(Boolean.TRUE));
        long deadline = Watchdog.deadline();
        try {
            while (!condition.get()) {
                long left = Watchdog.remaining(deadline, "the awaited condition", state);
                if (published.poll(left, TimeUnit.NANOSECONDS) == null) throw Watchdog.expired("an owner round after the last snapshot", state);
            }
        } finally {
            unsubscribe.run();
        }
    }
    public static void inactive(ZmuxPipe pipe) throws Exception {
        assertTrue(isInactive(pipe), "pipe still active");
    }
    public static boolean isInactive(ZmuxPipe pipe) throws Exception {
        // An empty snapshot: retirement completed already.
        return pipe.stats().map(state -> (state.outbound() == null || java.util.Set.of(PipeState.Outbound.FAILED, PipeState.Outbound.CLOSED).contains(state.outbound()))
                && (state.inbound() == null || state.inbound() == PipeState.Inbound.ENDED)).orElse(true);
    }
    public static ZmuxConfig config(EventLoops loops, int cap) {
        return configBuilder(loops, cap).build();
    }
    public static MultipathConfig.Builder paths(int cap) {
        return MultipathConfig.builder().steadyAttachments(cap).stabilityHold(Duration.ZERO)
                .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build());
    }

    public static ZmuxConfig.Builder configBuilder(EventLoops loops, int cap) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build()).multipath(paths(cap).build())
                .scheduling(Scheduling.builder().noProbation().build());
    }

    static void discardInput(ZmuxSession session) {
        session.driver.post(() -> io.zmux.internal.core.CoreProbe.discardInput(session.core, session.driver.lanes));
    }

    /** A pair of connected sessions and its listener. */
    public static final class Fixture implements AutoCloseable {
        public final ZmuxListener listener; public final ZmuxSession client, server;
        private ManualClock cleanupClock;

        public Fixture(ManualClock clock, ZmuxConfig cfg) throws Exception {
            this(cfg);
            cleanupClock = clock;
        }

        public Fixture(ZmuxConfig cfg) throws Exception {
            this(cfg, new MemoryBootstrap());
        }
        private Fixture(ZmuxConfig cfg, MemoryBootstrap bootstrap) throws Exception {
            this(cfg, cfg, bootstrap.client(), listener -> bootstrap.firstRecord.thenRun(() -> bootstrap.admit(listener)));
        }
        public Fixture(ZmuxConfig cfg, PipeIo[] io) throws Exception {
            this(cfg, cfg, io);
        }
        public Fixture(ZmuxConfig clientConfig, ZmuxConfig serverConfig, PipeIo[] io) throws Exception {
            this(clientConfig, serverConfig, io[0], listener -> listener.adapter().handle(io[1], JoinHint.inBand(TestAddr.peer("bootstrap"))));
        }
        private Fixture(ZmuxConfig cfg, ZmuxConfig serverConfig, PipeIo io, Consumer<ZmuxListener> admit) throws Exception {
            listener = Zmux.listener(ListenerConfig.of(serverConfig));
            ZmuxSession opened = null;
            try {
                admit.accept(listener);
                opened = Zmux.start(io, Role.CLIENT, cfg);
                server = listener.accept(Duration.ofSeconds(30));
                client = opened;
            } catch (Exception | Error failure) {
                if (opened != null) opened.abort(0, "");
                try { listener.close(); }
                catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }
        @Override public void close() throws IOException { close(cleanupClock); }

        public void close(ManualClock clock) throws IOException {
            if (clock == null) {
                client.close();
                server.close();
            } else {
                // A blocking graceful close cannot advance the script's clock.
                client.abort(0, "");
                server.abort(0, "");
            }
            discardInput(client);
            discardInput(server);
            try {
                if (clock != null) awaitLinger(clock);
                client.awaitClosed();
                server.awaitClosed();
            } finally {
                listener.close();
            }
        }

        /** After the script's last step, only the test can fire a remaining close or read-drain deadline. */
        private void awaitLinger(ManualClock clock) throws IOException {
            var closed = CompletableFuture.allOf(client.driver.closedFuture(), server.driver.closedFuture());
            long deadline = Watchdog.deadline();
            long horizon = io.zmux.internal.core.Session.closeCeiling();
            while (!closed.isDone()) {
                var armed = clock.whenDueBy(clock.now() + horizon);
                try {
                    CompletableFuture.anyOf(closed, armed).get(
                            Watchdog.remaining(deadline, "both sessions to close", () -> clock), TimeUnit.NANOSECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new java.io.InterruptedIOException("interrupted during close");
                } catch (java.util.concurrent.ExecutionException failure) {
                    throw new IOException(failure.getCause());
                } catch (java.util.concurrent.TimeoutException timeout) {
                    throw Watchdog.expired("both sessions to close", () -> clock);
                }
                if (!closed.isDone()) clock.advanceWithin(horizon);
            }
        }
    }

    public static CapacitySnapshot awaitCapacity(ZmuxSession session, Predicate<CapacitySnapshot> condition) throws Exception {
        var capacity = session.membership().capacity();
        long deadline = Watchdog.deadline();
        while (!condition.test(capacity)) {
            var last = capacity;
            capacity = session.membership().capacityChanged(capacity.observed())
                    .get(Watchdog.remaining(deadline, "the awaited capacity", () -> last), TimeUnit.NANOSECONDS);
        }
        return capacity;
    }

    /**
     * {@link #awaitCapacity(ZmuxSession, Predicate)} on a host clock: every turn first runs {@code pump}, which fires the
     * deadlines the session armed after the script's last move of the clock.
     */
    public static CapacitySnapshot awaitCapacity(ZmuxSession session, Predicate<CapacitySnapshot> condition, Runnable pump) throws Exception {
        var capacity = session.membership().capacity();
        long deadline = Watchdog.deadline();
        while (!condition.test(capacity)) {
            var last = capacity;
            long left = Watchdog.remaining(deadline, "the awaited capacity", () -> last);
            pump.run();
            var change = session.membership().capacityChanged(capacity.observed());
            try {
                capacity = change.get(Math.min(left, TimeUnit.MILLISECONDS.toNanos(20)), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException slice) {
                change.cancel(false);
                capacity = session.membership().capacity();
            }
        }
        return capacity;
    }

    /** Wait for the owner commands already queued, without requiring round-end publication. */
    public static void awaitOwners(ZmuxSession... sessions) throws IOException {
        for (var session : sessions) session.run(op -> null);
    }

    /** Post all markers before waiting for any of them. */
    private static void barrier(Duration timeout, Executor... loops) throws InterruptedException {
        var done = new CountDownLatch(loops.length);
        for (var loop : loops) loop.execute(done::countDown);
        assertTrue(done.await(timeout.toNanos(), TimeUnit.NANOSECONDS));
    }

    public static void awaitTurns(int turns, Executor... loops) throws InterruptedException {
        for (int turn = 0; turn < turns; turn++) barrier(Duration.ofSeconds(5), loops);
    }

    public static void afterRound(ZmuxSession session) throws InterruptedException {
        afterRound(session, Duration.ofSeconds(20));
    }

    /** The nested marker runs after the first task's round end, when stats are published. */
    public static void afterRound(ZmuxSession session, Duration timeout) throws InterruptedException {
        var loop = session.driver.loop();
        barrier(timeout, marker -> loop.execute(() -> loop.execute(marker)));
    }

    public record Pass<T>(T state, boolean settled) {}

    /** Count consecutive settled passes with no state change, including the transition from the initial state. */
    public static <T> void quiesce(T previous, int passes, Callable<Pass<T>> sample, Function<T, ?> diagnostics) throws Exception {
        long deadline = Watchdog.deadline();
        int stable = 0;
        while (stable < passes) {
            T last = previous;
            Watchdog.remaining(deadline, "quiescence", () -> diagnostics.apply(last));
            var current = sample.call();
            stable = current.settled() && current.state().equals(previous) ? stable + 1 : 0;
            previous = current.state();
        }
    }

    /** Both sides have received every record and the pending wakes held still for a whole pass. */
    public static void quiesce(Fixture fixture, ManualClock clock) throws Exception {
        quiesce(fixture.client, fixture.server, clock);
    }

    public static void quiesce(ZmuxSession client, ZmuxSession server, ManualClock clock) throws Exception {
        quiesce(null, 1, () -> {
            afterRound(server);
            afterRound(client);
            var c = client.stats();
            var s = server.stats();
            String state = c.recordsSent() + "/" + s.recordsReceived() + " " + s.recordsSent() + "/" + c.recordsReceived() + " " + clock.pending();
            return new Pass<>(state, c.recordsSent() == s.recordsReceived() && s.recordsSent() == c.recordsReceived());
        }, state -> state);
    }

    @FunctionalInterface public interface Wait { void await(CompletableFuture<?> ready) throws Exception; }

    /** A snapshot change wins a tie. Join and echo still pump an armed ACK when the operation finishes. */
    enum AckRace { SNAPSHOT, OPERATION }

    private static void awaitAckOrChange(ManualClock clock, Duration delay, Supplier<CompletableFuture<?>> change,
                                         AckRace race, Wait wait) throws Exception {
        var armed = clock.whenDueBy(clock.now() + delay.toNanos());
        var changed = change.get();
        if (race == AckRace.SNAPSHOT) {
            wait.await(CompletableFuture.anyOf(armed, changed));
            if (!changed.isDone()) clock.advance(delay);
        } else {
            wait.await(CompletableFuture.anyOf(changed, armed));
            if (armed.isDone()) clock.advance(delay);
        }
    }

    public static void awaitSnapshotOrAck(ManualClock clock, SessionControl control, SessionControl.Snapshot view) throws Exception {
        awaitAckOrChange(clock, Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), () -> ControlTestAccess.changed(control, view),
                AckRace.SNAPSHOT, ready -> ready.get(30, TimeUnit.SECONDS));
    }

    public static void awaitWithAcks(ManualClock clock, Duration delay, CompletableFuture<?> operation, Wait wait) throws Exception {
        while (!operation.isDone()) awaitAckOrChange(clock, delay, () -> operation, AckRace.OPERATION, wait);
    }

    /** {@link #observe(SessionControl, Predicate)} on a host clock, as {@link #awaitCapacity(ZmuxSession, Predicate, Runnable)}. */
    public static SessionControl.Snapshot observe(SessionControl control, Predicate<SessionControl.Snapshot> condition, Runnable pump)
            throws Exception {
        var snapshot = control.snapshot();
        long deadline = Watchdog.deadline();
        while (!condition.test(snapshot)) {
            var last = snapshot;
            long left = Watchdog.remaining(deadline, "the awaited control snapshot", () -> last);
            pump.run();
            var change = ControlTestAccess.changed(control, snapshot);
            try {
                snapshot = change.get(Math.min(left, TimeUnit.MILLISECONDS.toNanos(20)), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException slice) {
                change.cancel(false);
                snapshot = control.snapshot();
            }
        }
        return snapshot;
    }

    public static SessionControl.Snapshot observe(SessionControl control, Predicate<SessionControl.Snapshot> condition) throws Exception {
        var snapshot = control.snapshot();
        long deadline = Watchdog.deadline();
        while (!condition.test(snapshot)) {
            var last = snapshot;
            try {
                snapshot = ControlTestAccess.changed(control, snapshot)
                        .get(Watchdog.remaining(deadline, "the awaited control snapshot", () -> last), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException timeout) {
                throw Watchdog.expired("the awaited control snapshot", () -> last);
            }
        }
        return snapshot;
    }

    public static void leaveReceiveOnly(Fixture fixture) throws Exception {
        add(fixture, new MemberSpec("receive", List.of(new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()))));
        fixture.client.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().abort();
        awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.RECEIVE);
    }

    public static void leaveSendOnly(Fixture fixture) throws Exception {
        add(fixture, new MemberSpec("send", List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()))));
        fixture.client.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().abort();
        awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.SEND);
    }

    public static SessionTarget sendRecoveryTarget(String candidate) {
        var quota = SessionTarget.Quota.builder("send").count(1).directions(Directions.SEND).candidates(List.of(candidate)).build();
        return SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
    }

    public static CapacityChange change(ZmuxSession session, MemberSpec member, Set<MemberId> drain) throws IOException {
        var capacity = session.membership().capacity();
        return session.membership().beginChange(ChangeRequest.builder(capacity.policyRevision(), capacity.observed(), Duration.ofMinutes(1)).add(List.of(member)).drain(drain).build());
    }

    public static CarrierOpener memoryOpener(ZmuxListener listener, BiFunction<AttachmentSpec, io.zmux.carrier.PipeIo,
            io.zmux.carrier.PipeIo> edit) {
        return request -> {
            var carriers = new ArrayList<io.zmux.carrier.PipeIo>();
            for (var attachment : request.layout()) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(null));
                carriers.add(edit.apply(attachment, pair[0]));
            }
            return new CarrierOpener.Opened(carriers);
        };
    }

    public static Attempt.Result add(Fixture fixture, MemberSpec member) throws Exception {
        try (var change = change(fixture.client, member, Set.of())) {
            var result = change.startMember(0, memoryOpener(fixture.listener, (attachment, carrier) -> carrier))
                    .completion().get(Watchdog.DURATION.toNanos(), TimeUnit.NANOSECONDS);
            org.junit.jupiter.api.Assertions.assertEquals(Attempt.Disposition.CONFIRMED, result.disposition(),
                    () -> String.valueOf(result.error()));
            org.junit.jupiter.api.Assertions.assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
            return result;
        }
    }

    /**
     * Reports the carrier's second write (the joiner's Confirm, after its Hello) as taken at once
     * and delivers it delay later, as a socket does with bytes still in flight.
     */
    public static final class LateConfirm implements io.zmux.carrier.PipeWriter {
        final io.zmux.carrier.PipeWriter delegate; final java.util.concurrent.Executor delivery; final AtomicInteger writes = new AtomicInteger();
        final CompletableFuture<Void> delivered = new CompletableFuture<>();
        public LateConfirm(io.zmux.carrier.PipeWriter delegate, long delay) { this(delegate, CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS)); }
        public LateConfirm(io.zmux.carrier.PipeWriter delegate, java.util.concurrent.Executor delivery) {
            this.delegate = delegate;
            this.delivery = delivery;
        }
        @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
            int n = writes.incrementAndGet();
            if (n != 2) {
                // Later writes keep their order behind the held Confirm.
                if (n > 2) delivered.thenRun(() -> delegate.write(batch, done)); else delegate.write(batch, done);
                return;
            }
            var copy = java.nio.ByteBuffer.allocate(batch.bytes());
            for (int i = 0; i < batch.segmentCount(); i++) copy.put(batch.segment(i).duplicate());
            done.completed();
            delivery.execute(() -> delegate.write(io.zmux.carrier.OutboundBatch.of(copy.flip()), new Completion() {
                @Override public void completed() { delivered.complete(null); }
                @Override public void failed(Throwable cause) { delivered.complete(null); }
            }));
        }
        @Override public void close() { delivered.thenRun(delegate::close); }
        @Override public void abort(Throwable error) { delegate.abort(error); }
    }

    public static void refused(ZmuxSession s, Runnable callback) { s.binding.afterStartRefused = callback; }
    public static void hold(ZmuxSession s, java.util.concurrent.CountDownLatch gate) {
        var once = new java.util.concurrent.atomic.AtomicBoolean();
        s.binding.beforeStart = () -> {
            if (!once.compareAndSet(false, true)) return;
            boolean interrupted = false;
            for (;;) {
                try { gate.await(); break; } catch (InterruptedException e) { interrupted = true; }
            }
            if (interrupted) Thread.currentThread().interrupt();
        };
    }
    public static void defer(ZmuxSession s, java.util.function.Consumer<Runnable> callback) { s.binding.cancellationNotifier = callback; }
    public static void expire(EventLoops loops, java.time.Duration interval, io.zmux.adapter.Handled handled) throws Exception {
        ListenerStatsTest.expire(loops, interval, handled);
    }
    public static CompletableFuture<Void> advance(EventLoops loops, long nanos) {
        return loops.next().advanceTimersForTests(nanos);
    }
}
