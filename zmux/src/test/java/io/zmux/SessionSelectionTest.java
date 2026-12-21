package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.wire.TransportError;
import io.zmux.seal.RefusalException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Who chooses a new session's configuration, how often, and what the peer and the host learn when it starts none. */
@Timeout(30)
class SessionSelectionTest {
    private static final Duration WAIT = Duration.ofSeconds(10);

    private static ZmuxSession dial(ZmuxListener l, ZmuxConfig cfg) throws Exception {
        PipeIo[] p = MemoryPipe.pair(Framing.BYTE_STREAM);
        l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("client")));
        return Zmux.start(p[0], Role.CLIENT, cfg);
    }

    /** The terminal error of a session that client opened, whether or not its opening saw it already. */
    private static SessionError ended(ZmuxListener l, ZmuxConfig cfg) throws Exception {
        try (var c = dial(l, cfg)) {
            return c.awaitClosed();
        } catch (SessionClosedException closed) {
            return closed.error();
        }
    }

    private static void transportClose(long code, SessionError error) {
        assertEquals(code, assertInstanceOf(SessionError.TransportClosed.class, error).code());
    }

    @Test void aSessionIsSelectedOnceAndAJoinSelectsNone() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var budgets = new AtomicInteger();
            var base = SessionTestSupport.configBuilder(loops, 4);
            var offered = base
                    .shaping(ShapingConfig.builder().budget(() -> { budgets.incrementAndGet(); return io.zmux.shaping.ShapingBudget.LIGHTWEIGHT; }).build()).build();
            var offers = new CopyOnWriteArrayList<OfferRequest>();
            var sessions = new CopyOnWriteArrayList<SessionRequest>();
            var abandoned = new AtomicInteger();
            var lc = ListenerConfig.builder().session(SessionTestSupport.config(loops, 4))
                    .offerConfig(r -> { offers.add(r); return offered; })
                    .sessionConfig(r -> { sessions.add(r); return null; })
                    .onAbandon((id, cause) -> abandoned.incrementAndGet()).build();
            try (var l = Zmux.listener(lc); var c = dial(l, SessionTestSupport.config(loops, 4)); var s = l.accept(WAIT)) {
                assertEquals(1, sessions.size());
                assertSame(offered, sessions.getFirst().offered().orElseThrow());
                assertEquals(TestAddr.peer("client"), sessions.getFirst().identity().info().source());
                assertEquals(1, budgets.get(), "one budget for the session");
                PipeIo[] join = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(join[1], JoinHint.inBand(TestAddr.peer("client")));
                c.addPipe(join[0], PipeOptions.defaults());
                SessionTestSupport.await(s, () -> s.pipes().size() == 2);
                assertEquals(2, offers.size(), "parameters are offered before the carrier is known");
                assertTrue(offers.stream().allMatch(o -> o.layer().isEmpty()));
                assertEquals(1, sessions.size());
                assertEquals(1, budgets.get(), "a join draws none");
                assertEquals(0, abandoned.get());
            }
        }
    }

    @Test void readingAListenersConfigurationDrawsNoBudget() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var draws = new AtomicInteger();
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .shaping(ShapingConfig.builder().budget(() -> { draws.incrementAndGet(); return io.zmux.shaping.ShapingBudget.LIGHTWEIGHT; }).build()).build();
            try (var l = Zmux.listener(ListenerConfig.of(cfg))) {
                var silent = GlobalBoundTest.handle(l, "silent");
                SessionTestSupport.await(loops, () -> silent.written.get() > 0);
                assertEquals(0, draws.get(), "an offer is no session");
            }
        }
    }

    /** The parameters went out already: a selection may ask for more streams and leave what is not advertised free. */
    @Test void aSelectionRaisesOnlyGrants() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var base = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).maxIncomingStreams(2).build();
            var raised = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).maxIncomingStreams(64)
                    .timeouts(Timeouts.builder().joinTimeout(Duration.ofSeconds(3)).build()).build();
            var idle = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).maxIncomingStreams(2)
                    .timeouts(Timeouts.builder().maxIdleTimeout(Duration.ofSeconds(7)).build()).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(base).sessionConfig(r -> raised).build());
                 var c = dial(l, base); var s = l.accept(WAIT)) {
                assertNotNull(s);
                var opened = new java.util.ArrayList<ZmuxStream>(); // an unreachable handle releases its stream
                for (int i = 0; i < 10; i++) {
                    opened.add(c.openBi(Preamble.EMPTY));
                    opened.getLast().write(new byte[] {1});
                }
                for (int i = 0; i < 10; i++) assertNotNull(s.acceptBi());
                for (var stream : opened) stream.close();
            }
            var abandoned = new CopyOnWriteArrayList<Throwable>();
            try (var l = Zmux.listener(ListenerConfig.builder().session(base).sessionConfig(r -> idle)
                    .onAbandon((id, cause) -> abandoned.add(cause)).build())) {
                transportClose(TransportError.CONNECTION_REFUSED, ended(l, base));
                assertEquals(1, l.stats().rejected());
                assertEquals(1, abandoned.size());
            }
        }
    }

    @Test void aRefusedSelectionIsToldBehindTheParameters() throws Exception {
        record Case(String name, ListenerConfig.SessionSelector selector, long application, long transport) {}
        try (var loops = EventLoops.create(2)) {
            var base = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var ownTimeout = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .timeouts(Timeouts.builder().handshakeTimeout(Duration.ofSeconds(1)).build()).build();
            var foreignClock = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(new ManualClock().domain()).build()).build();
            for (var row : List.of(
                    new Case("host refusal", r -> { throw new RefusalException(77, "not you"); }, 77, -1),
                    new Case("checked", r -> { throw new java.io.IOException("no"); }, -1, TransportError.CONNECTION_REFUSED),
                    new Case("unchecked", r -> { throw new IllegalStateException("bug"); }, -1, TransportError.INTERNAL_ERROR),
                    new Case("handshake timeout", r -> ownTimeout, -1, TransportError.CONNECTION_REFUSED),
                    new Case("clock", r -> foreignClock, -1, TransportError.CONNECTION_REFUSED))) {
                var abandoned = new CopyOnWriteArrayList<CarrierIdentity>();
                try (var l = Zmux.listener(ListenerConfig.builder().session(base).sessionConfig(row.selector())
                        .onAbandon((id, cause) -> abandoned.add(id)).build())) {
                    var error = ended(l, base);
                    if (row.application() >= 0) {
                        var closed = assertInstanceOf(SessionError.ApplicationClosed.class, error, row.name());
                        assertEquals(row.application(), closed.code());
                        assertEquals("not you", closed.reason());
                    } else {
                        transportClose(row.transport(), error);
                    }
                    assertEquals(1, l.stats().rejected(), row.name());
                    assertEquals(0, l.stats().sessions(), row.name());
                    assertEquals(1, abandoned.size(), row.name());
                }
            }
        }
    }

    /** A refused client that stops reading costs its carrier for the close's own bound, not for the handshake's. */
    @Test void aRefusalToASilentReaderIsBounded() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var clock = new ManualClock();
            var base = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            var closeHeld = new java.util.concurrent.CompletableFuture<Void>();
            var closed = new java.util.concurrent.CompletableFuture<Void>();
            PipeIo[] p = MemoryPipe.pair(Framing.BYTE_STREAM);
            var serverWriter = p[1].writer();
            var stalling = PipeIo.of(p[1].reader(), new io.zmux.carrier.PipeWriter() {
                private boolean parameters = true;
                @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
                    if (!parameters) {
                        closeHeld.complete(null);
                        return;
                    }
                    parameters = false;
                    serverWriter.write(batch, done);
                }
                @Override public void close() {
                    closed.complete(null);
                    serverWriter.close();
                }
            });
            var lc = ListenerConfig.builder().session(base).limits(ListenerLimits.builder().noHandshakeTimeout().build())
                    .sessionConfig(r -> { throw new RefusalException(77, "not you"); }).build();
            try (var l = Zmux.listener(lc)) {
                l.adapter().handle(stalling, JoinHint.inBand(TestAddr.peer("client")));
                var client = Thread.ofVirtual().start(() -> {
                    try (var c = Zmux.start(p[0], Role.CLIENT, ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
                        c.awaitClosed();
                    } catch (Exception refused) { /* The carrier ended. */ }
                });
                closeHeld.get(10, java.util.concurrent.TimeUnit.SECONDS);
                SessionTestSupport.await(loops, () -> !clock.pending().isEmpty());
                clock.advance(Duration.ofNanos(io.zmux.internal.core.Session.closeLimit - 1));
                SessionTestSupport.awaitTurns(2, loops.next());
                assertFalse(closed.isDone(), "the bound runs on the listener's clock");
                clock.advance(Duration.ofNanos(1));
                closed.get(10, java.util.concurrent.TimeUnit.SECONDS);
                client.join();
                assertEquals(1, l.stats().rejected());
            }
        }
    }

    @Test void aFailedOfferClosesWithoutAByte() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var abandoned = new AtomicInteger();
            var lc = ListenerConfig.builder().session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())
                    .offerConfig(r -> { throw new IllegalStateException("bug"); })
                    .onAbandon((id, cause) -> abandoned.incrementAndGet()).build();
            try (var l = Zmux.listener(lc)) {
                var carrier = GlobalBoundTest.handle(l, "client");
                carrier.awaitClosed();
                assertEquals(0, carrier.written.get());
                assertEquals(1, l.stats().rejected());
                assertEquals(0, abandoned.get(), "it was no new session yet");
            }
        }
    }

    @Test void anUnacceptedSessionIsAbandonedOnce() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var base = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var abandoned = new CopyOnWriteArrayList<Throwable>();
            var l = Zmux.listener(ListenerConfig.builder().session(base).onAbandon((id, cause) -> abandoned.add(cause)).build());
            try (var first = dial(l, base); var taken = l.accept(WAIT); var waiting = dial(l, base)) {
                assertNotNull(taken);
                SessionTestSupport.await(loops, () -> l.queued.get() == 1);
                l.close();
                assertInstanceOf(SessionError.ApplicationClosed.class, waiting.awaitClosed());
                assertEquals(1, abandoned.size());
                assertInstanceOf(ListenerClosedException.class, abandoned.getFirst());
                assertNotNull(first.observation().ping(), "an accepted session is the host's");
            } finally { l.close(); }
        }
    }
}
