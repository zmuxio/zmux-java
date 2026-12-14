package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.HandshakeShaper;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.core.Session;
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
        var session = ZmuxConfig.builder().eventLoops(loops).clockDomain(domain).handshakeTimeout(HANDSHAKE).build();
        return ListenerConfig.builder().session(session).firstRecordTimeout(FIRST);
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
            assertFalse(clock.pending().contains(Session.MAX_LINGER));
            release.complete(null);
            clock.advance(HANDSHAKE.minusNanos(1));
            loops.next().advanceTimersForTests(HANDSHAKE.multipliedBy(2).toNanos()).get();
            assertEquals(Duration.ofNanos(1), deadline.remaining());
            assertFalse(transform.isDone());
            clock.advance(Duration.ofNanos(1));
            handled.closed().get();
            assertTrue(deadline.expired());
            assertTrue(transform.isCancelled());
            assertEquals(1, listener.stats().setupFailures());
            assertTrue(clock.pending().isEmpty());
        } finally {
            release.complete(null);
        }
    }

    @Test void tlsHandshakeExpiresOnListenerTime() throws Exception {
        try (var loops = EventLoops.create(1); var listener = Zmux.listen(NetworkTest.any(),
                config(loops).tls(TlsOptions.server(TestTls.server())).build());
             var peer = new Socket()) {
            peer.connect(listener.localAddress());
            clock.whenDueBy(HANDSHAKE.toNanos()).get();
            clock.advance(HANDSHAKE.minusNanos(1));
            loops.next().advanceTimersForTests(HANDSHAKE.multipliedBy(2).toNanos()).get();
            assertEquals(0, listener.stats().setupFailures());
            clock.advance(Duration.ofNanos(1));
            SessionTestSupport.await(loops, () -> listener.stats().setupFailures() == 1);
            assertTrue(clock.pending().isEmpty());
        }
    }

    @Test void sealReplyDelayUsesTheTransformClock() throws Exception {
        var delay = Duration.ofMillis(1);
        var server = ServerConfig.builder(SealTest.gate(null), SealTest.NODE)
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

    @Test void unstartedCloseAndLingerRunOnHostTime() throws Exception {
        for (boolean holdWrite : new boolean[] {true, false}) {
            var chosen = new ManualClock();
            try (var loops = EventLoops.create(1)) {
                var session = ZmuxConfig.builder().eventLoops(loops).clockDomain(chosen.domain()).build();
                try (var listener = Zmux.listener(config(loops).sessionConfigs((info, value) -> session).build())) {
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
                    // The close bound and the input drain wait on host I/O: the chosen clock holds neither.
                    assertTrue(chosen.pending().isEmpty());
                    // A host timer turn past both bounds ends the carrier; repeated until the bound is armed.
                    SessionTestSupport.await(loops, () -> {
                        loops.next().advanceTimersForTests(HANDSHAKE.toNanos()).get();
                        return handled.closed().isDone();
                    });
                    assertTrue(chosen.pending().isEmpty());
                    if (pair != null) {
                        pair[0].reader().close();
                        pair[0].writer().close();
                    }
                }
            }
        }
    }
}
