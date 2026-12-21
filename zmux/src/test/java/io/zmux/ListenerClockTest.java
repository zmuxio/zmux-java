package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.HandshakeShaper;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.carrier.OutboundBatch;
import io.zmux.seal.Seal;
import io.zmux.seal.ServerConfig;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Advancing only the native heap must leave the listener and its carriers alone. */
@Timeout(15)
class ListenerClockTest {
    private static final Duration HANDSHAKE = Duration.ofMinutes(1);
    private static final Duration FIRST = Duration.ofSeconds(2);
    private final ManualClock clock = new ManualClock();
    private final ClockDomain domain = clock.domain();

    private ListenerConfig.Builder config(EventLoops loops) {
        var session = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()).build();
        return ListenerConfig.builder().session(session).limits(ListenerLimits.builder().handshakeTimeout(HANDSHAKE).firstRecordTimeout(FIRST).build());
    }

    @Test void pairingAndFirstRecordHaveSeparateStarts() throws Exception {
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).build())) {
            var alone = new GlobalBoundTest.Fake(true, false);
            var up = new GlobalBoundTest.Fake(true, false);
            var down = new GlobalBoundTest.Fake(false, true);
            var adapter = listener.adapter();
            var a = adapter.handle(alone.io, JoinHint.pair(SplitBootstrapTest.token(1), true, TestAddr.peer("alone")));
            var u = adapter.handle(up.io, JoinHint.pair(SplitBootstrapTest.token(2), true, TestAddr.peer("up")));
            alone.sink.get();
            up.sink.get();
            clock.advance(FIRST);
            var d = adapter.handle(down.io, JoinHint.pair(SplitBootstrapTest.token(2), false, TestAddr.peer("down")));
            clock.whenDueBy(FIRST.multipliedBy(2).toNanos()).get();
            clock.advance(FIRST.minusNanos(1));
            loops.next().advanceTimersForTests(HANDSHAKE.multipliedBy(2).toNanos()).get();
            assertEquals(0, listener.stats().timedOut());
            clock.advance(Duration.ofNanos(1));
            u.closed().get();
            d.closed().get();
            assertEquals(1, listener.stats().timedOut());
            assertFalse(a.closed().isDone());
            clock.advance(HANDSHAKE.minus(FIRST.multipliedBy(2)));
            a.closed().get();
            assertEquals(2, listener.stats().timedOut());
            assertTrue(clock.pending().isEmpty());
        }
    }

    @Test void completedPeekBeatsExpiryQueuedBeforePublication() throws Exception {
        try (var loops = EventLoops.create(1)) {
            for (int i = 0; i < 200; i++) {
                var decision = new CompletableFuture<Admission.Decision>();
                var asked = new CompletableFuture<Void>();
                var admission = Admission.builder(1, (info, prefix, deadline) -> {
                    asked.complete(null);
                    return decision;
                }).peekTimeout(FIRST).build();
                try (var listener = Zmux.listener(config(loops).admission(admission).build())) {
                    var fake = GlobalBoundTest.handle(listener, "peek");
                    fake.sendZeros(1);
                    asked.get();
                    loops.next().execute(() -> {
                        // Queue the timer after the completion read its time but before its loop task.
                        clock.afterNextRead(() -> clock.advance(FIRST));
                        decision.complete(Admission.Decision.CLOSE);
                    });
                    fake.handled.closed().get();
                    assertEquals(0, listener.stats().admission().peekTimedOut());
                }
            }
        }
    }

    @Test void classifiedRecordRetiresItsTimerWhileParametersAreWritten() throws Exception {
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).build())) {
            for (int i = 0; i < 200; i++) {
                var fake = new GlobalBoundTest.Fake();
                var writing = new CompletableFuture<PipeWriter.Completion>();
                var writer = new PipeWriter() {
                    @Override public void write(OutboundBatch data, Completion done) { writing.complete(done); }
                    @Override public void close() { fake.io.writer().close(); }
                    @Override public void abort(Throwable cause) { fake.io.writer().abort(cause); }
                };
                var handled = listener.adapter().handle(PipeIo.of(fake.io.reader(), writer), JoinHint.inBand(null));
                var write = writing.get();
                fake.send(new byte[]{9, (byte) 0xff, 'Q', 'S', '0', 13, 10, 13, 10, 0});
                turn(loops);
                clock.advance(FIRST);
                turn(loops);
                assertEquals(0, listener.stats().timedOut());
                write.failed(new java.io.IOException("finish the test carrier"));
                handled.closed().get();
            }
        }
    }

    @Test void decisionAndStallFollowTheSameClock() throws Exception {
        var asked = new CompletableFuture<Admission.Deadline>();
        var decision = new CompletableFuture<Admission.Decision>();
        var admission = Admission.builder(0, (info, prefix, deadline) -> {
            asked.complete(deadline);
            return decision;
        }).peekTimeout(HANDSHAKE).stall(FIRST, FIRST).build();
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).admission(admission).build())) {
            var carrier = GlobalBoundTest.handle(listener, "stall");
            var deadline = asked.get();
            clock.advance(HANDSHAKE.minusNanos(1));
            assertEquals(Duration.ofNanos(1), deadline.remaining());
            assertFalse(deadline.expired());
            decision.complete(Admission.Decision.STALL);
            assertEquals(AdmissionVerdict.STALL, carrier.handled.verdict().get());
            long end = clock.now() + FIRST.toNanos();
            SessionTestSupport.await(loops, () -> clock.pending().equals(List.of(end)));
            clock.advance(FIRST.minusNanos(1));
            loops.next().advanceTimersForTests(HANDSHAKE.toNanos()).get();
            assertTrue(deadline.expired());
            assertFalse(carrier.handled.closed().isDone());
            clock.advance(Duration.ofNanos(1));
            carrier.handled.closed().get();
            assertTrue(clock.pending().isEmpty());
        }
    }

    @Test void transformUsesTheListenerClockAndOpeningReleaseHostTime() throws Exception {
        var asked = new CompletableFuture<Admission.Deadline>();
        var transform = new CompletableFuture<PipeIo>();
        var release = new CompletableFuture<Void>();
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops)
                .inboundTransform((io, context) -> { asked.complete(context.deadline()); return transform; }).build())) {
            var upgrade = new SessionTestSupport.TestUpgrade(() -> CompletableFuture.completedFuture(null), release);
            var handled = listener.adapter().admitFirst(new GlobalBoundTest.Fake().io, JoinHint.inBand(null), upgrade, null);
            var deadline = asked.get();
            // The opening write's release is host I/O: its one-linger watch is not on the listener clock.
            assertEquals(List.of(FIRST.toNanos()), clock.pending());
            release.complete(null);
            clock.advance(FIRST.minusNanos(1));
            loops.next().advanceTimersForTests(HANDSHAKE.multipliedBy(2).toNanos()).get();
            assertEquals(Duration.ofNanos(1), deadline.remaining());
            assertFalse(transform.isDone());
            clock.advance(Duration.ofNanos(1));
            handled.closed().get();
            assertTrue(deadline.expired());
            assertTrue(transform.isCancelled());
            assertEquals(1, listener.stats().timedOut());
            assertTrue(clock.pending().isEmpty());
        } finally {
            release.complete(null);
        }
    }

    @Test void tlsHandshakeExpiresOnListenerTime() throws Exception {
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).tls(TlsOptions.server(TestTls.server())).build()).serve(NetworkTest.any());
             var peer = new Socket()) {
            peer.connect(listener.localAddress());
            clock.whenDueBy(HANDSHAKE.toNanos()).get();
            clock.advance(HANDSHAKE.minusNanos(1));
            loops.next().advanceTimersForTests(HANDSHAKE.multipliedBy(2).toNanos()).get();
            assertEquals(0, listener.stats().timedOut());
            clock.advance(Duration.ofNanos(1));
            SessionTestSupport.await(loops, () -> listener.stats().timedOut() == 1);
            assertEquals(0, listener.stats().setupFailures());
            assertTrue(clock.pending().isEmpty());
        }
    }

    /** {setupFailures, timedOut, admission handshakeFailed, peekTimedOut, refused + closed}. */
    private static List<Long> counts(ZmuxListener listener) {
        var stats = listener.stats();
        var admission = stats.admission();
        return List.of(stats.setupFailures(), stats.timedOut(), admission.handshakeFailed(), admission.peekTimedOut(),
                stats.refused() + admission.closed());
    }

    @Test void aFailedOuterHandshakeIsATimeoutByTheListenerClockOnly() throws Exception {
        var undecided = Admission.builder(0, (info, prefix, deadline) -> new CompletableFuture<>()).build();
        for (boolean admits : new boolean[] {false, true}) {
            try (var loops = EventLoops.create(1);
                 var listener = Zmux.listener((admits ? config(loops).admission(undecided) : config(loops)).build())) {
                var peer = TestAddr.peer("reserved");
                var early = listener.adapter().reserve(peer, null);
                var late = listener.adapter().reserve(peer, null);
                early.handshakeFailed();
                listener.adapter().reserve(peer, null).handshakeFailed();
                clock.advance(HANDSHAKE.minusNanos(1));
                assertEquals(admits ? List.of(0L, 0L, 2L, 0L, 0L) : List.of(2L, 0L, 0L, 0L, 0L), counts(listener));
                clock.advance(Duration.ofNanos(1));
                late.handshakeFailed();
                assertEquals(admits ? List.of(0L, 0L, 3L, 0L, 0L) : List.of(2L, 1L, 0L, 0L, 0L), counts(listener));
            }
        }
    }

    @Test void aWithdrawnOuterHandshakeIsNoTimeoutHoweverLate() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var listener = Zmux.listener(config(loops).build());
            var slot = listener.adapter().reserve(TestAddr.peer("stopped"), null);
            listener.close();
            clock.advance(HANDSHAKE);
            slot.handshakeFailed();
            assertEquals(List.of(1L, 0L, 0L, 0L, 0L), counts(listener));
        }
    }

    @Test void anUpgradeFailureIsATimeoutOnceItsDeadlinePassed() throws Exception {
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).build())) {
            var failed = new SessionTestSupport.TestUpgrade(
                    () -> CompletableFuture.failedFuture(new java.io.IOException("upgrade")), CompletableFuture.completedFuture(null));
            listener.adapter().admitFirst(new GlobalBoundTest.Fake().io, JoinHint.inBand(null), failed, null).closed().get();
            assertEquals(List.of(1L, 0L, 0L, 0L, 0L), counts(listener));

            var slow = new CompletableFuture<Void>();
            var lost = listener.adapter().admitFirst(new GlobalBoundTest.Fake().io, JoinHint.inBand(null),
                    new SessionTestSupport.TestUpgrade(() -> slow, CompletableFuture.completedFuture(null)), null);
            clock.whenDueBy(FIRST.toNanos()).get();
            slow.completeExceptionally(new java.io.IOException("upgrade"));
            lost.closed().get();
            assertEquals(List.of(2L, 0L, 0L, 0L, 0L), counts(listener));

            var slot = listener.adapter().reserve(TestAddr.peer("late"), null);
            clock.advance(HANDSHAKE);
            slot.admitFirst(new GlobalBoundTest.Fake().io, JoinHint.inBand(null), failed, null).closed().get();
            assertEquals(List.of(2L, 1L, 0L, 0L, 0L), counts(listener));
        }
    }

    /** A domain at now whose timers come too late for every failure. */
    private static ClockDomain untimed(java.util.concurrent.atomic.AtomicLong now) {
        return new ClockDomain(new ClockDomain.Source() {
            @Override public long nanoTime() { return now.get(); }
            @Override public java.time.Instant wallTime() { return java.time.Instant.EPOCH; }
            @Override public Runnable schedule(long delay, Runnable task) { return () -> {}; }
        });
    }

    @Test void aLateTransformFailureIsATimeoutButARefusalStaysOne() throws Exception {
        record Case(Throwable failure, boolean late, long setup, long timedOut, long rejected) {}
        var broken = new java.io.IOException("layer");
        for (var c : List.of(new Case(broken, false, 1, 0, 0), new Case(broken, true, 0, 1, 0),
                new Case(new CarrierRejectedException(0, null, "denied"), true, 0, 0, 1),
                new Case(new CarrierRejectedException(0, null, "timeout"), true, 0, 1, 0),
                new Case(new CarrierRejectedException(0, null, "timeout"), false, 0, 0, 1))) {
            var now = new java.util.concurrent.atomic.AtomicLong();
            var untimed = untimed(now);
            try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops)
                    .session(ZmuxConfig.builder()
                            .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(untimed).build()).build()).inboundTransform((io, context) -> {
                if (c.late()) now.addAndGet(FIRST.toNanos());
                return CompletableFuture.failedFuture(c.failure());
            }).build())) {
                listener.adapter().handle(new GlobalBoundTest.Fake().io, JoinHint.inBand(null));
                SessionTestSupport.await(loops, () -> listener.stats().setupFailures() + listener.stats().timedOut() + listener.stats().rejected() > 0);
                assertEquals(c, new Case(c.failure(), c.late(), listener.stats().setupFailures(), listener.stats().timedOut(),
                        listener.stats().rejected()));
            }
        }
    }

    @Test void sealReplyDelayUsesTheTransformClock() throws Exception {
        var delay = Duration.ofMillis(1);
        var server = ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE)
                .shaper(view -> new HandshakeShaper.UnitPlan(0, 0, 0, delay)).build();
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops)
                .inboundTransform(Seal.server(server)).build())) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            listener.adapter().handle(pair[1], JoinHint.inBand(null));
            var handshake = Seal.establish(pair[0], SealTest.client().build());
            clock.whenDueBy(delay.toNanos()).get();
            clock.advance(delay.minusNanos(1));
            assertFalse(handshake.isDone());
            clock.advance(Duration.ofNanos(1));
            var io = handshake.get(5, TimeUnit.SECONDS);
            io.reader().close();
            io.writer().close();
        }
    }

    /** The close's writes and the linger after them have a deadline each, which nothing moves once it is set. */
    @Test void anUnstartedCloseLingersInFullAfterASlowWrite() throws Exception {
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).build())) {
            var fake = new GlobalBoundTest.Fake();
            var writes = new java.util.concurrent.LinkedBlockingQueue<PipeWriter.Completion>();
            var writer = new PipeWriter() {
                @Override public void write(OutboundBatch data, Completion done) { writes.add(done); }
                @Override public void close() { fake.io.writer().close(); }
                @Override public void abort(Throwable cause) { fake.io.writer().abort(cause); }
            };
            var handled = listener.adapter().handle(PipeIo.of(fake.io.reader(), writer), JoinHint.inBand(null));
            fake.sink.get();
            clock.whenDueBy(FIRST.toNanos()).get();
            clock.advance(FIRST);
            SessionTestSupport.await(loops, () -> listener.stats().timedOut() == 1);
            turn(loops);
            long bound = onlyDeadline();
            clock.advance(Duration.ofNanos(1));
            io.zmux.internal.spi.AdapterPorts.setup(handled).interrupt();
            turn(loops);
            assertEquals(bound, onlyDeadline(), "another end does not extend the writes");
            clock.advance(Duration.ofNanos(bound - clock.now() - 1));
            long written = clock.now();
            for (PipeWriter.Completion one; (one = writes.poll()) != null; turn(loops)) one.completed();
            long end = onlyDeadline();
            assertTrue(end > bound, "the linger is not cut at the bound of the writes");
            clock.advance(Duration.ofNanos(1));
            io.zmux.internal.spi.AdapterPorts.setup(handled).interrupt();
            turn(loops);
            assertEquals(end, onlyDeadline(), "another end does not extend the linger");
            clock.advance(Duration.ofNanos(end - clock.now() - 1));
            turn(loops);
            assertFalse(handled.closed().isDone());
            clock.advance(Duration.ofNanos(1));
            handled.closed().get();
            // The same whole linger as after a write that took no time.
            assertEquals(lingerAfterAnImmediateWrite(), end - written);
        }
    }

    private long lingerAfterAnImmediateWrite() throws Exception {
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).build())) {
            var fake = new GlobalBoundTest.Fake();
            listener.adapter().handle(fake.io, JoinHint.inBand(null));
            fake.sink.get();
            clock.whenDueBy(clock.now() + FIRST.toNanos()).get();
            clock.advance(FIRST);
            SessionTestSupport.await(loops, () -> listener.stats().timedOut() == 1);
            turn(loops);
            return onlyDeadline() - clock.now();
        }
    }

    private static void turn(EventLoops loops) throws Exception { loops.next().advanceTimersForTests(0).get(); }

    private long onlyDeadline() {
        var pending = clock.pending();
        assertEquals(1, pending.size(), pending::toString);
        return pending.getFirst();
    }

    @Test void aFailedParameterWriteIsASetupFailureUntilItsDeadline() throws Exception {
        for (boolean late : new boolean[] {false, true}) {
            var now = new java.util.concurrent.atomic.AtomicLong();
            var untimed = untimed(now);
            try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops)
                    .session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(untimed).build()).build()).build())) {
                var held = new GlobalBoundTest.Fake();
                var writer = new PipeWriter() {
                    @Override public void write(OutboundBatch data, Completion done) {
                        if (late) now.addAndGet(FIRST.toNanos());
                        done.failed(new java.io.IOException("carrier"));
                    }
                    @Override public void close() { held.io.writer().close(); }
                    @Override public void abort(Throwable cause) { held.io.writer().abort(cause); }
                };
                listener.adapter().handle(PipeIo.of(held.io.reader(), writer), JoinHint.inBand(null)).closed().get();
                assertEquals(late ? List.of(0L, 1L, 0L, 0L, 0L) : List.of(1L, 0L, 0L, 0L, 0L), counts(listener));
                assertEquals(0, listener.stats().rejected());
            }
        }
    }

    /** A refused Join stalls until its own deadline, however long the host's onReject takes. */
    @Test void aSlowRejectObserverDoesNotExtendTheStall() throws Exception {
        var pendingJoin = Duration.ofMillis(800);
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).limits(ListenerLimits.builder().pendingJoinTimeout(pendingJoin).build())
                .onReject(info -> clock.advance(pendingJoin.minusNanos(1))).rejection(RejectInfo.Action.STALL).build())) {
            var fake = new GlobalBoundTest.Fake();
            var handled = listener.adapter().handle(fake.io, JoinHint.inBand(null));
            var hello = new byte[96];
            hello[0] = io.zmux.internal.join.Hello.PROFILE_JOIN;
            hello[1] = 3; // an unassigned Suite
            fake.send(hello);
            SessionTestSupport.await(loops, () -> clock.now() > 0 && !clock.pending().isEmpty());
            assertEquals(List.of(pendingJoin.toNanos()), clock.pending());
            assertFalse(handled.closed().isDone());
            clock.advance(Duration.ofNanos(1));
            handled.closed().get();
            assertEquals(1, listener.stats().rejected());
        }
    }

    /** The halves are one input from their pairing on: either arrival order and either order of their ends count once. */
    @Test void aPairedSplitCarrierThatFailsCountsOnce() throws Exception {
        for (int size : new int[] {1, 2}) for (boolean upFirst : new boolean[] {false, true}) for (boolean upEndsFirst : new boolean[] {false, true}) {
            for (boolean garbage : new boolean[] {false, true}) {
                try (var loops = EventLoops.create(size); var listener = Zmux.listener(config(loops).build())) {
                    var up = new GlobalBoundTest.Fake(true, false);
                    var down = new GlobalBoundTest.Fake(false, true);
                    var first = half(listener, upFirst ? up : down, upFirst);
                    turns(loops, size);
                    var second = half(listener, upFirst ? down : up, !upFirst);
                    turns(loops, size);
                    var u = upFirst ? first : second;
                    var d = upFirst ? second : first;
                    if (garbage) up.send(garbage());
                    else {
                        io.zmux.internal.spi.AdapterPorts.setup(upEndsFirst ? u : d).interrupt();
                        turns(loops, size);
                        io.zmux.internal.spi.AdapterPorts.setup(upEndsFirst ? d : u).interrupt();
                    }
                    u.closed().get();
                    d.closed().get();
                    turns(loops, size);
                    assertEquals(garbage ? 1 : 0, listener.stats().rejected());
                    assertEquals(garbage ? 0 : 1, listener.stats().refused());
                    assertEquals(0, listener.stats().timedOut());
                }
            }
        }
    }

    /** A half that fails before its partner arrives was never paired: the partner, refused or left alone, is an input of its own. */
    @Test void aHalfThatFailsUnpairedCountsApartFromItsPartner() throws Exception {
        for (boolean tokenHeld : new boolean[] {true, false}) {
            try (var loops = EventLoops.create(2); var listener = Zmux.listener(config(loops).build())) {
                var closing = new CompletableFuture<Void>();
                var release = new CompletableFuture<Void>();
                var sink = new CompletableFuture<io.zmux.carrier.PipeReader.Sink>();
                var reader = new io.zmux.carrier.PipeReader() {
                    @Override public void start(Sink s) { sink.complete(s); }
                    @Override public void close() { closing.complete(null); release.join(); }
                };
                try {
                    var token = SplitBootstrapTest.token(3);
                    var u = listener.adapter().handle(PipeIo.of(reader, PipeIo.NO_WRITER), JoinHint.pair(token, true, TestAddr.peer("up")));
                    sink.get().onLent(java.nio.ByteBuffer.wrap(garbage()), () -> {});
                    closing.get(); // the half failed; its token is held until its carrier closed
                    assertEquals(1, listener.stats().rejected());
                    if (!tokenHeld) {
                        release.complete(null);
                        u.closed().get();
                    }
                    var d = half(listener, new GlobalBoundTest.Fake(false, true), false);
                    if (!tokenHeld) {
                        clock.whenDueBy(HANDSHAKE.toNanos()).get();
                        clock.advance(HANDSHAKE);
                    }
                    d.closed().get();
                    assertEquals(tokenHeld ? 2 : 1, listener.stats().rejected());
                    assertEquals(tokenHeld ? 0 : 1, listener.stats().timedOut());
                    release.complete(null);
                    u.closed().get();
                } finally {
                    release.complete(null);
                }
            }
        }
    }

    private static io.zmux.adapter.Handled half(ZmuxListener listener, GlobalBoundTest.Fake fake, boolean uplink) {
        return listener.adapter().handle(fake.io, JoinHint.pair(SplitBootstrapTest.token(3), uplink, TestAddr.peer(uplink ? "up" : "down")));
    }

    private static byte[] garbage() {
        var garbage = new byte[64];
        java.util.Arrays.fill(garbage, (byte) 0xff);
        return garbage;
    }

    /** Every loop runs what was queued on it and what that queued on another one. */
    private static void turns(EventLoops loops, int size) throws Exception {
        for (int i = 0; i < 3 * size; i++) turn(loops);
    }

    @Test void aWithdrawnCarrierCountsOnceAtEveryStep() throws Exception {
        var asked = new java.util.concurrent.LinkedBlockingQueue<Object>();
        var undecided = Admission.builder(0, (info, prefix, deadline) -> {
            asked.add(deadline);
            return new CompletableFuture<>();
        }).build();
        InboundTransform pending = (io, context) -> {
            asked.add(context);
            return new CompletableFuture<>();
        };
        record Step(String name, java.util.function.UnaryOperator<ListenerConfig.Builder> with, boolean asks) {}
        for (var step : List.of(new Step("first record", b -> b, false), new Step("admission", b -> b.admission(undecided), true),
                new Step("transform", b -> b.inboundTransform(pending), true))) {
            try (var loops = EventLoops.create(1); var listener = Zmux.listener(step.with().apply(config(loops)).build())) {
                var carrier = GlobalBoundTest.handle(listener, "withdrawn");
                if (step.asks()) assertNotNull(asked.poll(5, TimeUnit.SECONDS), step.name());
                else carrier.sink.get();
                io.zmux.internal.spi.AdapterPorts.setup(carrier.handled).interrupt();
                SessionTestSupport.await(loops, () -> counts(listener).getLast() > 0);
                assertEquals(List.of(0L, 0L, 0L, 0L, 1L), counts(listener), step.name());
            }
        }
        try (var loops = EventLoops.create(1); var listener = Zmux.listener(config(loops).build())) {
            var slot = listener.adapter().reserve(TestAddr.peer("handed"), null);
            io.zmux.internal.spi.AdapterPorts.reservation(slot).setup().interrupt();
            slot.handle(new GlobalBoundTest.Fake().io, JoinHint.inBand(null)).closed().get();
            assertEquals(List.of(0L, 0L, 0L, 0L, 1L), counts(listener));
        }
    }

    @Test void unstartedCloseAndLingerRunOnTheListenerClock() throws Exception {
        for (boolean holdWrite : new boolean[] {true, false}) {
            try (var loops = EventLoops.create(1)) {
                try (var listener = Zmux.listener(config(loops).build())) {
                    var fake = new GlobalBoundTest.Fake();
                    var pair = holdWrite ? MemoryPipe.pair(Framing.BYTE_STREAM) : null;
                    var io = pair == null ? fake.io : PipeIo.of(fake.io.reader(), pair[1].writer());
                    var handled = listener.adapter().handle(io, JoinHint.inBand(null));
                    fake.sink.get();
                    loops.next().advanceTimersForTests(HANDSHAKE.toNanos()).get();
                    assertEquals(0, listener.stats().timedOut());
                    clock.advance(FIRST);
                    SessionTestSupport.await(loops, () -> listener.stats().timedOut() == 1
                            && (holdWrite || (fake.written.get() > 0 && fake.isClosed())));
                    // The close bound and the linger after it are the listener's: host timers do not end them.
                    SessionTestSupport.await(loops, () -> !clock.pending().isEmpty());
                    loops.next().advanceTimersForTests(HANDSHAKE.toNanos()).get();
                    assertFalse(handled.closed().isDone());
                    SessionTestSupport.await(loops, () -> {
                        loops.next().advanceTimersForTests(0).get(); // a turn of the owner: it arms and fires on its loop
                        for (long due : clock.pending()) clock.advance(Duration.ofNanos(Math.max(0, due - clock.now())));
                        return handled.closed().isDone();
                    });
                    assertTrue(clock.pending().isEmpty());
                    if (pair != null) {
                        pair[0].reader().close();
                        pair[0].writer().close();
                    }
                }
            }
        }
    }
}
