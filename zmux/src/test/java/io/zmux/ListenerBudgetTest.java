package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.core.CarrierAdmission;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.OfferWriter;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.spi.SetupControl;
import io.zmux.internal.wire.FrameType;
import io.zmux.seal.CommitRequest;
import io.zmux.seal.Credential;
import io.zmux.seal.Gate;
import io.zmux.seal.Profile;
import io.zmux.seal.RefusalException;
import io.zmux.seal.Resolution;
import io.zmux.seal.Seal;
import io.zmux.seal.SealTestAccess;
import io.zmux.seal.ServerConfig;
import io.zmux.testutil.Watchdog;
import io.zmux.testutil.Wire;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** What carriers without a session cost a listener's budget, what a refused peer is told, and sessions above a lowered limit. */
@Timeout(60)
class ListenerBudgetTest {
    private static final Duration WAIT = Duration.ofSeconds(30);

    /** A carrier that records what the listener writes. */
    private static final class Carrier implements PipeWriter, AdapterPorts.ReleasingHalf {
        final CompletableFuture<PipeReader.Sink> input = new CompletableFuture<>();
        final CompletableFuture<Void> closed = new CompletableFuture<>();
        private final ByteArrayOutputStream output = new ByteArrayOutputStream();
        final PipeIo io = PipeIo.of(new PipeReader() {
            @Override public void start(Sink sink) { input.complete(sink); }
            @Override public void close() {}
        }, this);

        @Override public synchronized void write(OutboundBatch batch, Completion done) {
            for (int i = 0; i < batch.segmentCount(); i++) {
                byte[] bytes = new byte[batch.segment(i).remaining()];
                batch.segment(i).duplicate().get(bytes);
                output.writeBytes(bytes);
            }
            done.completed();
        }
        synchronized byte[] written() { return output.toByteArray(); }
        @Override public void close() { closed.complete(null); }
        @Override public CompletableFuture<Void> released() { return closed; }

        /** Sends the first record of a new session and nothing else. */
        void start(ZmuxConfig cfg) {
            var role = CoreConfig.Role.INITIATOR;
            var sink = input.orTimeout(30, TimeUnit.SECONDS).join();
            sink.onLent(ByteBuffer.wrap(OfferWriter.encode(cfg.coreSettings(role, role).local(), false)), () -> {});
            sink.onEnd();
        }
    }

    private static InetSocketAddress source(int i) throws IOException {
        return new InetSocketAddress(InetAddress.getByAddress(new byte[] {10, 0, (byte) (i >> 8), (byte) i}), 1);
    }

    /** Hundreds of carriers from as many sources send nothing: a resumption and a new session still go through. */
    @Test void silentCarriersLeaveRoom() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var cfg = ListenerResourcesTest.config(loops);
            var budget = MemoryBudget.create(ZmuxConfig.DEFAULT_MEMORY_BUDGET);
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).memoryBudget(budget).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                c.pipes().getFirst().abort();
                SessionTestSupport.awaitEvent(SessionEvent.SessionSuspended.class, () -> s.nextEvent(WAIT));
                SessionTestSupport.awaitEvent(SessionEvent.SessionSuspended.class, () -> c.nextEvent(WAIT));
                long base = budget.used();
                var silent = new ArrayList<Carrier>();
                int offered = 0;
                for (int i = 0; i < 1022; i++) {
                    var carrier = new Carrier();
                    silent.add(carrier);
                    l.adapter().handle(carrier.io, JoinHint.inBand(source(i)));
                    // The reader starts before the offer in one task of the carrier's loop.
                    carrier.input.get(30, TimeUnit.SECONDS);
                }
                SessionTestSupport.awaitTurns(2, loops.next(), loops.next());
                for (var carrier : silent) if (carrier.written().length != 0) offered++;
                long held = budget.used() - base, free = budget.limit() - budget.used();
                assertEquals(0, l.stats().refused());
                assertTrue(offered > 0);
                assertFalse(budget.pressure());
                assertTrue(held <= free, "hold " + held + ", free " + free);
                assertFalse(s.isClosed());

                c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                SessionTestSupport.awaitEvent(SessionEvent.SessionResumed.class, () -> s.nextEvent(WAIT));
                try (var next = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var accepted = l.accept(WAIT)) {
                    assertEquals(CoreConfig.defaults().local().initialMaxData, accepted.core.localParams().initialMaxData,
                            "an identified session gets its whole window");
                    next.abort(0, "");
                    accepted.abort(0, "");
                }
                for (var carrier : silent) carrier.input.join().onEnd();
                c.abort(0, "");
                s.abort(0, "");
                l.close();
                SessionTestSupport.await(loops, () -> budget.used() == 0);
            }
        }
    }

    /** A session's memory is no offer any more: the next carrier's share comes from all that is free. */
    @Test void aSessionLeavesTheShareOfOffers() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var cfg = SessionTestSupport.config(loops, 1);
            var budget = MemoryBudget.unlimited();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).memoryBudget(budget).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                long used = budget.used();
                budget.setLimit(2 * used);
                var carrier = new Carrier();
                l.adapter().handle(carrier.io, JoinHint.inBand(source(1)));
                SessionTestSupport.await(loops, () -> carrier.written().length != 0);
                long offered = budget.used() - used;
                assertTrue(offered > used * 2 / 5 && offered < used * 3 / 5, offered + " of " + used);
                carrier.input.join().onEnd();
                c.abort(0, "");
                s.abort(0, "");
            }
        }
    }

    /** Clients that stop before the Finish hold offers: the next one still authenticates and gets its session. */
    @Test void unfinishedHandshakesLeaveRoom() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var cfg = SealTest.sessions(loops).security(SecurityConfig.builder().allowRecordMode((c, m, p) -> true).build()).build();
            var budget = MemoryBudget.create(64L << 20);
            var server = ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE).allowRecordMode((c, m, p) -> true).build();
            var lc = ListenerConfig.builder().session(cfg).memoryBudget(budget).inboundTransform(Seal.server(server))
                    .limits(ListenerLimits.builder().maxPendingPerSource(64).noHandshakeTimeout().build()).build();
            var stopped = new ArrayList<SocketChannel>();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                int carried = 0;
                for (int i = 0; i < 40; i++) {
                    var ch = SocketChannel.open(l.localAddress());
                    stopped.add(ch);
                    SealTestAccess.handshakeUpToFinish(ch);
                    if (SealTestAccess.heldFirstBytes() != null) carried++;
                }
                assertTrue(carried > 0);
                assertFalse(budget.pressure());
                assertTrue(budget.used() <= budget.limit() * 3 / 4, "used " + budget.used());
                var pipe = SealTest.establish(SealTest.tcp(l.localAddress()), SealTest.client().build());
                try (var c = Zmux.start(pipe, Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    SealTest.echo(c, s);
                }
            } finally {
                for (var ch : stopped) ch.close();
            }
        }
    }

    /** The parameters, then the close: its type, code and reason. */
    private static void assertRefused(byte[] wire, long code, String reason) throws Exception {
        var buf = ByteBuffer.wrap(wire);
        var first = CarrierAdmission.classify(buf, 0, wire.length, 65535);
        assertEquals(CarrierAdmission.Kind.SESSION, first.kind());
        buf.position(first.firstRecordLength());
        var close = new ArrayList<Long>();
        assertEquals(buf.remaining() - 1, Wire.varint(buf));
        close.add(Wire.varint(buf));
        close.add(Wire.varint(buf));
        assertEquals(List.of(FrameType.CLOSE_APPLICATION, code), close);
        byte[] text = new byte[Math.toIntExact(Wire.varint(buf))];
        buf.get(text);
        assertEquals(reason, new String(text, java.nio.charset.StandardCharsets.UTF_8));
        assertFalse(buf.hasRemaining());
    }

    @Test void theHostsRefusalNeedsNoFundedOffer() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            for (boolean told : new boolean[] {true, false}) {
                var budget = MemoryBudget.create(0);
                var offered = new CompletableFuture<Boolean>();
                var lc = ListenerConfig.builder().session(cfg).memoryBudget(budget).sessionConfig(request -> {
                    offered.complete(request.offered().isPresent());
                    throw told ? new RefusalException(42, "full") : new IOException("private");
                }).build();
                try (var l = Zmux.listener(lc)) {
                    var carrier = new Carrier();
                    l.adapter().handle(carrier.io, JoinHint.inBand(null));
                    carrier.start(cfg);
                    carrier.closed.get(30, TimeUnit.SECONDS);
                    assertFalse(offered.join());
                    if (told) assertRefused(carrier.written(), 42, "full");
                    else assertEquals(0, carrier.written().length, "any other failure stays silent");
                    assertEquals(1, l.stats().rejected());
                    assertEquals(0, budget.used());
                }
            }
        }
    }

    /** Shaping still holds the offer back: it goes out before the close, not lost. */
    @Test void theHostsRefusalFollowsADelayedOffer() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var clock = new ManualClock();
            long delay = 1_000_000;
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .shaping(ShapingConfig.builder().shaper(ShapingTest.firstDelay(delay, false)).build()).build();
            var budget = MemoryBudget.create(ZmuxConfig.DEFAULT_MEMORY_BUDGET);
            var offered = new CompletableFuture<Boolean>();
            var lc = ListenerConfig.builder().session(cfg).memoryBudget(budget).sessionConfig(request -> {
                offered.complete(request.offered().isPresent());
                throw new RefusalException(42, "full");
            }).build();
            try (var l = Zmux.listener(lc)) {
                var carrier = new Carrier();
                l.adapter().handle(carrier.io, JoinHint.inBand(null));
                SessionTestSupport.await(loops, () -> clock.pending().contains(delay));
                assertEquals(0, carrier.written().length);
                carrier.start(cfg); // The clock stands still: the refusal does not wait for the delay.
                assertTrue(offered.get(30, TimeUnit.SECONDS));
                carrier.closed.get(30, TimeUnit.SECONDS);
                assertRefused(carrier.written(), 42, "full");
                assertEquals(0, budget.used());
            }
        }
    }

    @Test void theCommitRefusalNeedsNoFundedOffer() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var cfg = SealTest.sessions(loops).build();
            for (var failure : List.of(new RefusalException(7, "policy"), new Exception("private"))) {
                Gate gate = new Gate() {
                    @Override public Resolution resolve(byte[] handle, SocketAddress src) { return Resolution.of(SealTest.HP.psk()); }
                    @Override public Credential credential(byte[] handle, Profile p, byte[] key, SocketAddress src) { return null; }
                    @Override public Object commit(CommitRequest request, SocketAddress src) throws Exception { throw failure; }
                };
                var budget = MemoryBudget.create(0);
                var lc = ListenerConfig.builder().session(cfg).memoryBudget(budget).rejection(RejectInfo.Action.CLOSE)
                        .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(SealTest.NODE).build())).build();
                try (var l = Zmux.listener(lc)) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    l.adapter().handle(pair[1], JoinHint.inBand(null));
                    var pipe = SealTest.establish(pair[0], SealTest.client().build());
                    assertNull(io.zmux.internal.loop.PipeIoAccess.get().records(pipe).firstBytes(), "no parameters in message 2");
                    SessionError why;
                    try (var c = Zmux.start(pipe, Role.CLIENT, cfg)) {
                        why = c.awaitClosed(WAIT);
                    } catch (SessionClosedException closed) {
                        why = closed.error();
                    }
                    if (failure instanceof RefusalException) assertEquals(new SessionError.ApplicationClosed(7, "policy", true), why);
                    else {
                        assertFalse(why instanceof SessionError.ApplicationClosed, why.toString());
                        assertFalse(why instanceof SessionError.TransportClosed t && t.isConnectionRefused(), why.toString());
                    }
                    SessionTestSupport.await(loops, () -> budget.used() == 0);
                }
            }
        }
    }

    /** An offer that a transform asked for and never sent gives its grant back when the host refuses the client. */
    @Test void aRefusalReleasesAnUnsentOffer() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            for (var failure : List.of(new RefusalException(42, "full"), new IOException("private"))) {
                var budget = MemoryBudget.create(ZmuxConfig.DEFAULT_MEMORY_BUDGET);
                var held = new CompletableFuture<Long>();
                var lc = ListenerConfig.builder().session(cfg).memoryBudget(budget).inboundTransform((pipe, context) -> {
                    var setup = SetupControl.of(context);
                    long before = budget.used();
                    boolean offered = setup.offer(RecordMode.SEALED, "layer", 8192).length != 0;
                    held.complete(offered ? budget.used() - before : 0);
                    setup.authenticated(pipe);
                    return CompletableFuture.failedFuture(failure);
                }).build();
                try (var l = Zmux.listener(lc)) {
                    var carrier = new Carrier();
                    l.adapter().handle(carrier.io, JoinHint.inBand(null));
                    assertTrue(held.get(30, TimeUnit.SECONDS) > 0, "the offer holds its grant");
                    SessionTestSupport.await(loops, () -> l.stats().rejected() + l.stats().setupFailures() == 1);
                    SessionTestSupport.await(loops, () -> budget.used() == 0);
                    if (failure instanceof RefusalException) {
                        carrier.start(cfg);
                        carrier.closed.get(30, TimeUnit.SECONDS);
                        assertRefused(carrier.written(), 42, "full");
                    } else assertEquals(0, carrier.written().length, "any other failure stays silent");
                }
                assertEquals(0, budget.used());
            }
        }
    }

    /** An offer that does not fit message 2 is given back at once, and a refusal at the commit leaves nothing behind. */
    @Test void anOfferThatDoesNotFitTheReplyIsReleased() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var cfg = SealTest.sessions(loops).build();
            int data = SealTest.largestAppData(cfg, Profile.XXHFS_PSK0_CHACHA);
            for (var failure : List.of(new RefusalException(7, "policy"), new Exception("private"))) {
                var budget = MemoryBudget.create(ZmuxConfig.DEFAULT_MEMORY_BUDGET);
                var atCommit = new CompletableFuture<Long>();
                var offers = new java.util.concurrent.atomic.AtomicInteger();
                Gate gate = new Gate() {
                    @Override public Resolution resolve(byte[] handle, SocketAddress src) { return Resolution.of(SealTest.HP.psk()); }
                    @Override public Credential credential(byte[] handle, Profile p, byte[] key, SocketAddress src) { return null; }
                    @Override public Object commit(CommitRequest request, SocketAddress src) throws Exception {
                        atCommit.complete(budget.used());
                        throw failure;
                    }
                };
                var server = ServerConfig.builder(gate).staticKey(SealTest.NODE).noMaxAppData()
                        .appData((m, peer) -> CompletableFuture.completedFuture(java.util.Optional.of(new byte[data]))).build();
                var lc = ListenerConfig.builder().session(cfg).memoryBudget(budget).rejection(RejectInfo.Action.CLOSE)
                        .offerConfig(request -> { offers.incrementAndGet(); return cfg; }).inboundTransform(Seal.server(server)).build();
                try (var l = Zmux.listener(lc)) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    l.adapter().handle(pair[1], JoinHint.inBand(null));
                    var pipe = SealTest.establish(pair[0], SealTest.client().allowedProfiles(Profile.XXHFS_PSK0_CHACHA).noMaxAppData().build());
                    assertNull(io.zmux.internal.loop.PipeIoAccess.get().records(pipe).firstBytes(), "no parameters in message 2");
                    assertEquals(0, atCommit.get(30, TimeUnit.SECONDS), "nothing is held for the record left out");
                    assertEquals(1, offers.get());
                    SessionTestSupport.await(loops, () -> l.stats().rejected() + l.stats().setupFailures() == 1);
                    pipe.reader().close();
                    pipe.writer().close();
                    SessionTestSupport.await(loops, () -> budget.used() == 0);
                }
            }
        }
    }

    /** Open streams keep moving data on what they hold; what needs a new grant is refused until the limit allows it. */
    @Test void sessionsWorkAboveALoweredLimit() throws Exception {
        for (long limit : new long[] {0, 1, 1 << 20}) {
            var budget = MemoryBudget.unlimited();
            var transitions = new java.util.concurrent.atomic.AtomicInteger();
            try (var loops = EventLoops.create(2); var threads = Executors.newVirtualThreadPerTaskExecutor()) {
                var cfg = SessionTestSupport.configBuilder(loops, 4).memoryBudget(budget).build();
                var inbound = SessionTestSupport.config(loops, 4);
                try (var l = Zmux.listener(ListenerConfig.builder().session(inbound).memoryBudget(budget).build()).serve(NetworkTest.any());
                     var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT);
                     var up = c.openUni(Preamble.EMPTY); var down = s.openUni(Preamble.EMPTY)) {
                    up.write(new byte[] {1});
                    down.write(new byte[] {1});
                    var fromClient = s.acceptUni();
                    var fromServer = c.acceptUni();
                    assertEquals(1, fromClient.read(new byte[1], 0, 1));
                    assertEquals(1, fromServer.read(new byte[1], 0, 1));
                    try (var watch = budget.subscribePressure(event -> transitions.incrementAndGet())) {
                        assertNotNull(watch);
                        budget.setLimit(limit);
                        long start = budget.used();
                        assertTrue(start > limit);
                        assertTrue(budget.pressure());

                        byte[] payload = new byte[8 << 20];
                        new java.util.Random(7).nextBytes(payload);
                        var writes = List.of(threads.submit(() -> { up.write(payload); up.finish(); return null; }),
                                threads.submit(() -> { down.write(payload); down.finish(); return null; }));
                        var reads = List.of(threads.submit((Callable<byte[]>) () -> fromClient.inputStream().readAllBytes()),
                                threads.submit((Callable<byte[]>) () -> fromServer.inputStream().readAllBytes()));
                        for (var read : reads) assertArrayEquals(payload, read.get(30, TimeUnit.SECONDS));
                        for (var write : writes) write.get(30, TimeUnit.SECONDS);
                        assertTrue(budget.used() <= start, "use grew from " + start + " to " + budget.used());
                        assertEquals(1, budget.snapshot().sequence());

                        assertThrows(MemoryBudgetException.class, () -> c.openBi(Preamble.EMPTY));
                        assertFalse(c.isClosed());
                        assertFalse(s.isClosed());
                    }
                    budget.setLimit(Long.MAX_VALUE);
                    assertFalse(budget.pressure());
                    c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    SealTest.echo(c, s);
                    c.abort(0, "");
                    s.abort(0, "");
                }
                SessionTestSupport.await(loops, () -> budget.used() == 0);
            }
        }
    }

    /**
     * Streams whose peer never reads fill its window and stop, replies on them included. Another stream still moves its
     * data both ways, one opened before they stopped as well as one opened after, also when more goes wrong.
     */
    @ParameterizedTest
    @MethodSource("unreadStreams")
    void unreadStreamsLeaveTheOthersMoving(String limit, int pipes, int unread, boolean backlog, String trouble) throws Exception {
        var budget = MemoryBudget.unlimited();
        try (var loops = EventLoops.create(2); var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            // Eight unread streams together stay below the session's window, which would otherwise stop every stream.
            var windows = Windows.builder().initialStreamReceiveWindow(64 << 10).build();
            var cfg = SessionTestSupport.configBuilder(loops, 4).memoryBudget(budget).windows(windows).build();
            var inbound = SessionTestSupport.configBuilder(loops, 4).windows(windows).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(inbound).memoryBudget(budget).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                SpliceTest.GateWriter gate = null;
                ZmuxPipe second = null;
                if (pipes == 2) {
                    var io = Zmux.dial(l.localAddress(), DialOptions.DEFAULT);
                    gate = new SpliceTest.GateWriter(io.writer());
                    second = c.addPipe(PipeIo.of(io.reader(), gate).withFraming(io.framing()), PipeOptions.defaults());
                }
                Runnable lower = () -> budget.setLimit(limit.equals("equal") ? budget.used() : Long.parseLong(limit));
                var earlier = new Movers(c, s);
                var stuck = new ArrayList<ZmuxStream>();
                for (int i = 0; i < unread; i++) {
                    var stream = c.openBi(Preamble.EMPTY);
                    stream.write(new byte[] {1});
                    stuck.add(stream);
                    stuck.add(s.acceptBi());
                }
                if (!backlog) lower.run();
                var taken = new java.util.concurrent.atomic.AtomicLong();
                var writers = new ArrayList<java.util.concurrent.Future<?>>();
                for (var stream : stuck) {
                    writers.add(threads.submit(() -> {
                        var piece = new byte[1000];
                        while (true) {
                            stream.write(piece);
                            taken.addAndGet(piece.length);
                        }
                    }));
                }
                if (backlog) {
                    SessionTestSupport.await(loops, () -> taken.get() > stuck.size() * (256L << 10));
                    lower.run();
                }
                // Stopped: every window is full and nothing more is taken over many rounds of both loops.
                Callable<Void> stopped = () -> {
                    SessionTestSupport.quiesce(-1L, 20, () -> {
                        SessionTestSupport.afterRound(c);
                        SessionTestSupport.afterRound(s);
                        boolean full = true;
                        for (var stream : stuck) full &= stream.stats().bytesAcknowledged() == 64 << 10;
                        return new SessionTestSupport.Pass<>(taken.get(), full);
                    }, state -> state);
                    return null;
                };
                stopped.call();

                earlier.move(threads);
                // Whether a new stream finds memory is not the point here: it opens with room, then the limit returns.
                budget.setLimit(Long.MAX_VALUE);
                var later = new Movers(c, s);
                lower.run();
                stopped.call();
                var held = new ArrayList<Chunk>();
                switch (trouble) {
                    case "urgent stream" -> later.streams.getFirst().setPriority(new Priority(0, false));
                    case "reset" -> stuck.getFirst().reset(1);
                    case "held views" -> { for (var stream : stuck) held.add(stream.readChunk(64 << 10)); }
                    case "blocked carrier" -> gate.paused = true;
                    case "failed carrier" -> second.abort();
                    default -> { }
                }
                later.move(threads);
                for (var writer : writers.subList(trouble.equals("reset") ? 1 : 0, writers.size()))
                    assertFalse(writer.isDone(), "the unread stream still waits");
                held.forEach(Chunk::close);
                c.abort(0, "");
                s.abort(0, "");
                SessionTestSupport.discardInput(c);
                SessionTestSupport.discardInput(s);
                // Both owners must have processed the abort before their close timers can fire.
                SessionTestSupport.afterRound(c);
                SessionTestSupport.afterRound(s);
                for (var session : List.of(c, s)) {
                    session.driver.loop().advanceTimersForTests(io.zmux.internal.core.Session.MAX_LINGER)
                            .get(30, TimeUnit.SECONDS);
                }
                for (var writer : writers) assertThrows(java.util.concurrent.ExecutionException.class, () -> writer.get(30, TimeUnit.SECONDS));
            }
            // The last storage returns after the aborted carriers linger, outside any round of the loops.
            long deadline = Watchdog.deadline();
            while (budget.used() != 0) {
                Watchdog.remaining(deadline, "the return of every byte", budget::used);
                Thread.sleep(1);
            }
        }
    }

    static java.util.stream.Stream<Arguments> unreadStreams() {
        var troubles = java.util.stream.Stream.of("urgent stream", "reset", "held views", "blocked carrier", "failed carrier")
                .flatMap(trouble -> java.util.stream.Stream.of("0", "equal").map(limit -> Arguments.of(limit, 2, 8, false, trouble)));
        return java.util.stream.Stream.concat(troubles, java.util.stream.Stream.of("0", "equal").flatMap(limit -> java.util.stream.IntStream.of(1, 2).boxed()
                .flatMap(pipes -> java.util.stream.IntStream.of(1, 8).boxed().flatMap(unread ->
                        java.util.stream.Stream.of(false, true).map(backlog -> Arguments.of(limit, pipes, unread, backlog, "none"))))));
    }

    /** Streams of either side, one of them both ways, accepted by the other. */
    private static final class Movers {
        final List<ZmuxSendStream> streams = new ArrayList<>();
        final List<ZmuxReceiveStream> peers = new ArrayList<>();

        Movers(ZmuxSession c, ZmuxSession s) throws Exception {
            for (var ends : List.of(List.of(c, s), List.of(s, c))) {
                streams.add(ends.get(0).openUni(Preamble.EMPTY));
                streams.getLast().write(new byte[] {1});
                peers.add(ends.get(1).acceptUni());
            }
            var both = c.openBi(Preamble.EMPTY);
            both.write(new byte[] {1});
            var reply = s.acceptBi();
            reply.write(new byte[] {1});
            streams.addAll(List.of(both, reply));
            peers.addAll(List.of(reply, both));
            for (var peer : peers) assertEquals(1, peer.read(new byte[1], 0, 1));
        }

        /** Sends 1 MiB on every stream and reads it at its peer. */
        void move(java.util.concurrent.ExecutorService threads) throws Exception {
            byte[] payload = new byte[1 << 20];
            new java.util.Random(11).nextBytes(payload);
            var writes = new ArrayList<java.util.concurrent.Future<?>>();
            var reads = new ArrayList<java.util.concurrent.Future<byte[]>>();
            for (var stream : streams) writes.add(threads.submit(() -> { stream.write(payload); stream.finish(); return null; }));
            for (var peer : peers) reads.add(threads.submit(() -> peer.inputStream().readAllBytes()));
            for (var write : writes) write.get(30, TimeUnit.SECONDS);
            for (var read : reads) assertArrayEquals(payload, read.get(30, TimeUnit.SECONDS));
        }
    }

    /** A limit below use refuses what a limit equal to use refuses, and nothing else; a higher limit admits it again. */
    @Test void aLimitBelowUseActsAsALimitEqualToUse() throws Exception {
        var equal = grantsAt(0);
        assertEquals(equal, grantsAt(1));
        assertEquals(equal, grantsAt(Long.MAX_VALUE));
    }

    /** What a new stream, the reply on a stream of the peer and a join come to with the limit that far below use. */
    private static List<String> grantsAt(long below) throws Exception {
        var budget = MemoryBudget.unlimited();
        var outcomes = new java.util.ArrayList<String>();
        try (var loops = EventLoops.create(2)) {
            var cfg = SessionTestSupport.configBuilder(loops, 4).memoryBudget(budget).build();
            try (var l = Zmux.listener(ListenerConfig.of(SessionTestSupport.config(loops, 4))).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT);
                 var asked = s.openBi(Preamble.EMPTY)) {
                asked.write(new byte[] {1});
                var answered = c.acceptBi();
                assertEquals(1, answered.read(new byte[1], 0, 1));
                SessionTestSupport.afterRound(c);
                long used = budget.used();
                budget.setLimit(Math.max(0, used - below));
                Callable<?> open = () -> { try (var stream = c.openBi(Preamble.EMPTY)) { stream.write(new byte[] {2}); return null; } };
                Callable<?> reply = () -> { answered.write(new byte[] {2}); return null; };
                Callable<?> join = () -> c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                for (var grant : List.of(open, reply, join)) {
                    try {
                        grant.call();
                        outcomes.add("granted");
                    } catch (MemoryBudgetException refused) {
                        outcomes.add("refused");
                    }
                }
                assertFalse(c.isClosed());
                budget.setLimit(Long.MAX_VALUE);
                for (var grant : List.of(open, reply, join)) grant.call();
                // The probe streams may still wait to be accepted at s, so s opens this one.
                SealTest.echo(s, c);
                c.abort(0, "");
                s.abort(0, "");
            }
            SessionTestSupport.await(loops, () -> budget.used() == 0);
            return outcomes;
        }
    }

    /** Pressure can begin without exhausting the budget: a lower limit that exhausts it still ends a suspended session. */
    @Test void aLowerLimitUnderPressureEndsSuspendedSessions() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var cfg = ListenerResourcesTest.config(loops);
            var budget = MemoryBudget.unlimited();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).memoryBudget(budget).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                long hold = 1L << 30;
                assertTrue(budget.ledger.tryCharge(hold));
                budget.setLimit(budget.used());
                budget.ledger.release(hold / 8);
                assertTrue(budget.pressure());
                c.pipes().getFirst().abort();
                SessionTestSupport.awaitEvent(SessionEvent.SessionSuspended.class, () -> s.nextEvent(WAIT));
                SessionTestSupport.afterRound(s);
                assertFalse(s.isClosed());
                assertEquals(1, budget.snapshot().sequence());
                budget.setLimit(hold / 2);
                assertInstanceOf(SessionError.ResumeTimeout.class, s.awaitClosed(WAIT));
                assertEquals(1, budget.snapshot().sequence());
                budget.ledger.release(hold - hold / 8);
                c.abort(0, "");
            }
        }
    }
}
