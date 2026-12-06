package io.zmux;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.adapter.Upgrade;
import io.zmux.internal.spi.AdapterPorts.ReleasingHalf;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

final class SessionTestSupport {
    private SessionTestSupport() {}

    /** A simulated upgrade, with no independent write unless the test supplies one. */
    record TestUpgrade(Supplier<CompletionStage<?>> step, CompletionStage<?> released) implements Upgrade {
        TestUpgrade(Supplier<CompletionStage<?>> step) { this(step, CompletableFuture.completedFuture(null)); }
        @Override public CompletionStage<?> open() { return step.get(); }
    }

    @FunctionalInterface interface Checked { boolean get() throws Exception; }

    /** Consumes events through the requested type, using the caller's wait for each event. */
    static <T extends SessionEvent> T awaitEvent(Class<T> type, Callable<SessionEvent> next) throws Exception {
        for (;;) {
            var event = next.call();
            if (type.isInstance(event)) return type.cast(event);
        }
    }

    /** Waits for the condition, which is checked again after every round of the session's owner, within the watchdog. */
    static void await(ZmuxSession session, Checked condition) throws Exception {
        await(session, () -> "", condition);
    }

    /** {@link #await(ZmuxSession, Checked)}; a timeout also reports {@code extra}, such as the host clock. */
    static void await(ZmuxSession session, Supplier<?> extra, Checked condition) throws Exception {
        await(condition, session.driver.loop()::observeRoundsForTests, () -> {
            try { return session.capacity() + " " + extra.get(); } catch (Exception e) { return e; }
        });
    }

    static void await(EventLoops loops, Checked condition) throws Exception {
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
    static void inactive(ZmuxPipe pipe) throws Exception {
        assertTrue(isInactive(pipe), "pipe still active");
    }
    static boolean isInactive(ZmuxPipe pipe) throws Exception {
        // An empty snapshot: retirement completed already.
        return pipe.stats().map(state -> (state.outbound() == null || java.util.Set.of(PipeState.Outbound.FAILED, PipeState.Outbound.CLOSED).contains(state.outbound()))
                && (state.inbound() == null || state.inbound() == PipeState.Inbound.ENDED)).orElse(true);
    }
    static ZmuxConfig config(EventLoops loops, int cap) {
        return configBuilder(loops, cap).build();
    }
    static ZmuxConfig.Builder configBuilder(EventLoops loops, int cap) {
        return ZmuxConfig.builder().eventLoops(loops).sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(cap)).withStabilityHold(Duration.ZERO))
                .pipeAuth(PipeAuth.psk(new byte[32]).withEndToEnd()).noProbation();
    }

    /** A connected memory pipe whose first write can be staged before listener admission. */
    static final class MemoryBootstrap implements PipeWriter, ReleasingHalf {
        private final PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        final CompletableFuture<Void> firstRecord = new CompletableFuture<>();

        PipeIo client() { return pair[0].withHalves(pair[0].reader(), this); }

        void admit(ZmuxListener listener) {
            admit(listener, UnaryOperator.identity());
        }

        void admit(ZmuxListener listener, UnaryOperator<PipeIo> observe) {
            listener.adapter().handle(observe.apply(pair[1]), JoinHint.inBand(TestAddr.peer("bootstrap")));
        }

        @Override public void write(OutboundBatch batch, Completion done) {
            pair[0].writer().write(batch, done);
            firstRecord.complete(null);
        }

        @Override public void close() { pair[0].writer().close(); }
        @Override public void abort(Throwable cause) { pair[0].writer().abort(cause); }
        @Override public CompletionStage<Void> released() { return ((ReleasingHalf) pair[0].writer()).released(); }
    }

    static final class Fixture implements AutoCloseable {
        final ZmuxListener listener; final ZmuxSession client, server;
        Fixture(ZmuxConfig cfg) throws Exception {
            this(cfg, new MemoryBootstrap());
        }
        private Fixture(ZmuxConfig cfg, MemoryBootstrap bootstrap) throws Exception {
            this(cfg, cfg, bootstrap.client(), listener -> bootstrap.firstRecord.thenRun(() -> bootstrap.admit(listener)));
        }
        Fixture(ZmuxConfig cfg, PipeIo[] io) throws Exception {
            this(cfg, cfg, io);
        }
        Fixture(ZmuxConfig clientConfig, ZmuxConfig serverConfig, PipeIo[] io) throws Exception {
            this(clientConfig, serverConfig, io[0], listener -> listener.adapter().handle(io[1], JoinHint.inBand(TestAddr.peer("bootstrap"))));
        }
        private Fixture(ZmuxConfig cfg, ZmuxConfig serverConfig, PipeIo io, Consumer<ZmuxListener> admit) throws Exception {
            listener = Zmux.listener(ListenerConfig.of(serverConfig));
            ZmuxSession opened = null;
            try {
                admit.accept(listener);
                opened = Zmux.open(io, Role.CLIENT, cfg);
                server = listener.accept(Duration.ofSeconds(30));
                client = opened;
            } catch (Exception | Error failure) {
                if (opened != null) opened.abort(0, "");
                try { listener.close(); }
                catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }
        @Override public void close() throws IOException { client.close(); server.close(); client.awaitClosed(); server.awaitClosed(); listener.close(); }
    }

    static CapacitySnapshot awaitCapacity(ZmuxSession session, Predicate<CapacitySnapshot> condition) throws Exception {
        var capacity = session.capacity();
        long deadline = Watchdog.deadline();
        while (!condition.test(capacity)) {
            var last = capacity;
            capacity = session.awaitCapacityChange(capacity.observed())
                    .get(Watchdog.remaining(deadline, "the awaited capacity", () -> last), TimeUnit.NANOSECONDS);
        }
        return capacity;
    }

    /**
     * {@link #awaitCapacity(ZmuxSession, Predicate)} on a host clock: every turn first runs {@code pump}, which fires the
     * deadlines the session armed after the script's last move of the clock.
     */
    static CapacitySnapshot awaitCapacity(ZmuxSession session, Predicate<CapacitySnapshot> condition, Runnable pump) throws Exception {
        var capacity = session.capacity();
        long deadline = Watchdog.deadline();
        while (!condition.test(capacity)) {
            var last = capacity;
            long left = Watchdog.remaining(deadline, "the awaited capacity", () -> last);
            pump.run();
            var change = session.awaitCapacityChange(capacity.observed());
            try {
                capacity = change.get(Math.min(left, TimeUnit.MILLISECONDS.toNanos(20)), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException slice) {
                change.cancel(false);
                capacity = session.capacity();
            }
        }
        return capacity;
    }

    /**
     * Rounds of both loops until every record either side sent was received by the other and the clock's pending wakes
     * held still for a whole pass: what the last fired wakes started (a probe, the ACK it draws) has run.
     */
    static void quiesce(Fixture fixture, SpliceHooksTest.ManualClock clock) throws Exception {
        String last = null;
        long deadline = Watchdog.deadline();
        for (;;) {
            CloseLingerTest.afterRound(fixture.server);
            CloseLingerTest.afterRound(fixture.client);
            var c = fixture.client.stats();
            var s = fixture.server.stats();
            String state = c.recordsSent() + "/" + s.recordsReceived() + " " + s.recordsSent() + "/" + c.recordsReceived() + " " + clock.pending();
            if (c.recordsSent() == s.recordsReceived() && s.recordsSent() == c.recordsReceived() && state.equals(last)) return;
            last = state;
            String seen = state;
            Watchdog.remaining(deadline, "the session pair to quiesce", () -> seen);
        }
    }

    /** {@link #observe(SessionControl, Predicate)} on a host clock, as {@link #awaitCapacity(ZmuxSession, Predicate, Runnable)}. */
    static SessionControl.Snapshot observe(SessionControl control, Predicate<SessionControl.Snapshot> condition, Runnable pump)
            throws Exception {
        var snapshot = control.snapshot();
        long deadline = Watchdog.deadline();
        while (!condition.test(snapshot)) {
            var last = snapshot;
            long left = Watchdog.remaining(deadline, "the awaited control snapshot", () -> last);
            pump.run();
            var change = control.awaitSnapshotChange(snapshot);
            try {
                snapshot = change.get(Math.min(left, TimeUnit.MILLISECONDS.toNanos(20)), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException slice) {
                change.cancel(false);
                snapshot = control.snapshot();
            }
        }
        return snapshot;
    }

    static SessionControl.Snapshot observe(SessionControl control, Predicate<SessionControl.Snapshot> condition) throws Exception {
        var snapshot = control.snapshot();
        long deadline = Watchdog.deadline();
        while (!condition.test(snapshot)) {
            var last = snapshot;
            try {
                snapshot = control.awaitSnapshotChange(snapshot)
                        .get(Watchdog.remaining(deadline, "the awaited control snapshot", () -> last), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException timeout) {
                throw Watchdog.expired("the awaited control snapshot", () -> last);
            }
        }
        return snapshot;
    }

    static void leaveReceiveOnly(Fixture fixture) throws Exception {
        add(fixture, new MemberSpec("receive", List.of(new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()))));
        fixture.client.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().abort();
        awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.RECEIVE);
    }

    static void leaveSendOnly(Fixture fixture) throws Exception {
        add(fixture, new MemberSpec("send", List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()))));
        fixture.client.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().abort();
        awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.SEND);
    }

    static SessionTarget sendRecoveryTarget(String candidate) {
        var quota = SessionTarget.Quota.builder("send").count(1).directions(Directions.SEND).candidates(List.of(candidate)).build();
        return new SessionTarget(1, List.of(new SessionTarget.Group("repair", List.of(quota), SessionTarget.Rotation.NONE)), List.of());
    }

    static CapacityChange change(ZmuxSession session, MemberSpec member, Set<MemberId> drain) throws IOException {
        var capacity = session.capacity();
        return session.beginChange(new ChangeRequest(capacity.policyRevision(), capacity.observed(), Duration.ofMinutes(1),
                List.of(member), drain, 0));
    }

    static CarrierOpener memoryOpener(ZmuxListener listener, BiFunction<AttachmentSpec, io.zmux.carrier.PipeIo,
            io.zmux.carrier.PipeIo> edit) {
        return (scope, request) -> {
            var carriers = new ArrayList<io.zmux.carrier.PipeIo>();
            for (var attachment : request.layout()) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(null));
                carriers.add(edit.apply(attachment, pair[0]));
            }
            return new CarrierOpener.Opened(carriers);
        };
    }

    static Attempt.Result add(Fixture fixture, MemberSpec member) throws Exception {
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
    static final class LateConfirm implements io.zmux.carrier.PipeWriter {
        final io.zmux.carrier.PipeWriter delegate; final java.util.concurrent.Executor delivery; final AtomicInteger writes = new AtomicInteger();
        final CompletableFuture<Void> delivered = new CompletableFuture<>();
        LateConfirm(io.zmux.carrier.PipeWriter delegate, long delay) { this(delegate, CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS)); }
        LateConfirm(io.zmux.carrier.PipeWriter delegate, java.util.concurrent.Executor delivery) {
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

}
