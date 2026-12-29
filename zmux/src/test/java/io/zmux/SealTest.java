package io.zmux;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.HandshakeShaper;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeChannel;
import io.zmux.carrier.PipeIo;
import io.zmux.seal.*;
import io.zmux.seal.Credential;
import io.zmux.seal.SecureCarrierException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Establish through the public API, over real listeners and sessions. */
@Timeout(60)
class SealTest {
    static final byte[] SECRET = new byte[32];
    static final HandlePsk HP;
    static final StaticKey NODE;
    static final Duration WAIT = Duration.ofSeconds(10);

    static {
        try {
            HP = HandlePsk.derive(SECRET, "test".getBytes(UTF_8), null);
            byte[] seed = new byte[32];
            Arrays.fill(seed, (byte) 7);
            NODE = StaticKey.fromScalar(seed);
        } catch (SecureCarrierException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    static Gate gate(Credential cred) {
        return new Gate() {
            @Override public io.zmux.seal.Resolution resolve(byte[] handle, SocketAddress src) throws Exception {
                if (!Arrays.equals(handle, HP.handle())) return null;
                return io.zmux.seal.Resolution.of(HP.psk());
            }
            @Override public Credential credential(byte[] handle, io.zmux.seal.Profile profile, byte[] keyId, SocketAddress src) { return cred; }
            @Override public Object commit(io.zmux.seal.CommitRequest a, SocketAddress src) { return "committed"; }
        };
    }

    static MultipathConfig.Builder paths() { return MultipathConfig.builder().steadyAttachments(4); }

    static ZmuxConfig.Builder sessions(EventLoops loops) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build()).multipath(paths().build())
                .scheduling(Scheduling.builder().noProbation().build());
    }

    static ClientConfig.Builder client() {
        return ClientConfig.builder().anchor(new PinAnchor(io.zmux.seal.KeyId.of(io.zmux.seal.KeyAlg.X25519, NODE.publicKey()))).psk(HP.handle(), HP.psk());
    }

    static PipeIo tcp(InetSocketAddress at) throws Exception {
        SocketChannel ch = SocketChannel.open(at);
        return PipeChannel.pipe(ch, ch, Framing.BYTE_STREAM, 1 << 16);
    }

    static PipeIo establish(PipeIo p, ClientConfig c) throws Exception {
        return Seal.establish(p, c).toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    static void echo(ZmuxSession c, ZmuxSession s) throws Exception {
        byte[] data = new byte[100_000];
        new java.util.Random(1).nextBytes(data);
        Thread t = Thread.ofVirtual().start(() -> {
            try {
                ZmuxStream st = s.acceptBi();
                byte[] got = st.inputStream().readAllBytes();
                st.write(got);
                st.finish();
            } catch (Exception ignored) { /* The client's read fails. */ }
        });
        ZmuxStream st = c.openBi(Preamble.EMPTY);
        st.write(data);
        st.finish();
        assertArrayEquals(data, st.inputStream().readAllBytes());
        t.join();
    }

    private static int readToEnd(SocketChannel ch) {
        ByteBuffer b = ByteBuffer.allocate(4096);
        int total = 0;
        try {
            for (int n; (n = ch.read(b)) >= 0; b.clear()) total += n;
        } catch (java.io.IOException reset) { /* An abortive end is an end. */ }
        return total;
    }

    /** A secure carrier first and only an end-to-end check configured: further pipes join on the carrier's exporter. */
    @Test void multipathOnASecureCarrierWithEndToEndOnly() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = sessions(loops).multipath(SealTest.paths().pipeAuth(PipeAuth.builder().endToEnd(true).build()).build()).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any());
                 var c = Zmux.start(establish(tcp(l.localAddress()), client().build()), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                ZmuxPipe joined = c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                assertTrue(joined.id().value() > 0);
                assertEquals(2, c.pipes().size());
                echo(c, s);
            }
        }
    }

    @Test void establishExporterSupersedesConfiguredPipeAuth() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var serverConfig = sessions(loops).multipath(SealTest.paths().pipeAuth(PipeAuth.builder().exporter(true).build()).build()).build();
            var lc = ListenerConfig.builder().session(serverConfig)
                    .inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build();
            try (var listener = Zmux.listener(lc).serve(NetworkTest.any())) {
                for (var auth : List.of(PipeAuth.builder().psk(SECRET).endToEnd(true).build(), PipeAuth.builder().deferredPsk(true).build())) {
                    var clientConfig = sessions(loops).multipath(SealTest.paths().pipeAuth(auth).build()).build();
                    PipeIo pipe = establish(tcp(listener.localAddress()), client().build());
                    byte[] first = io.zmux.internal.loop.PipeIoAccess.get().records(pipe).firstBytes();
                    byte[] prefix = io.zmux.internal.wire.Records.transportParametersPrefix();
                    assertNotNull(first);
                    assertArrayEquals(prefix, Arrays.copyOf(first, prefix.length));
                    try (var client = Zmux.start(pipe, Role.CLIENT, clientConfig); var server = listener.accept(WAIT)) {
                        assertTrue(client.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults()).id().value() > 0);
                        echo(client, server);
                    }
                }
            }
        }
    }

    @Test void commitRefusalClosesTheSessionWhoseParametersWereCarried() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = sessions(loops).build();
            for (var failure : List.of(new Exception("private reason"), new io.zmux.seal.RefusalException(117, "denied"))) {
                var rejected = new CompletableFuture<RejectInfo>();
                Gate gate = new Gate() {
                    @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) { return io.zmux.seal.Resolution.of(HP.psk()); }
                    @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { return null; }
                    @Override public Object commit(io.zmux.seal.CommitRequest request, SocketAddress src) throws Exception {
                        throw failure;
                    }
                };
                var lc = ListenerConfig.builder().session(cfg).onReject(rejected::complete)
                        .rejection(RejectInfo.Action.CLOSE)
                        .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE).build())).build();
                try (var listener = Zmux.listener(lc)) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                    var pipe = establish(pair[0], client().build());
                    assertNotNull(io.zmux.internal.loop.PipeIoAccess.get().records(pipe).firstBytes());
                    SessionError why;
                    try (var client = Zmux.start(pipe, Role.CLIENT, cfg)) {
                        why = client.awaitClosed(WAIT);
                    } catch (SessionClosedException closed) {
                        if (!(failure instanceof io.zmux.seal.RefusalException)) {
                            assertInstanceOf(ConnectionRefusedException.class, closed);
                        }
                        why = closed.error();
                    }
                    if (failure instanceof io.zmux.seal.RefusalException refusal) {
                        assertEquals(new SessionError.ApplicationClosed(refusal.code(), refusal.reason(), true), why);
                    } else {
                        var closed = assertInstanceOf(SessionError.TransportClosed.class, why);
                        assertTrue(closed.isConnectionRefused());
                        assertEquals("", closed.reason());
                    }
                    var info = rejected.get(5, TimeUnit.SECONDS);
                    assertEquals("commit", info.reason());
                    assertSame(failure, info.error().getCause());
                    assertEquals(0, listener.stats().sessions());
                }
            }
        }
    }

    /** Every refusal of an authenticated client that has the parameters is told on the protected pipe. */
    @Test void anAuthenticatedClientLearnsWhyItsSessionEnds() throws Exception {
        record Case(String name, java.util.concurrent.Callable<Object> commit, boolean mode, boolean select, long code, boolean abandoned) {}
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = sessions(loops).build();
            for (var row : List.of(
                    new Case("commit failed unchecked", () -> { throw new IllegalStateException("bug"); }, true, true,
                            io.zmux.internal.wire.TransportError.INTERNAL_ERROR, false),
                    new Case("record mode", () -> "value", false, true, io.zmux.internal.wire.TransportError.CONNECTION_REFUSED, false),
                    new Case("session refused", () -> "value", true, false, -1, true))) {
                Gate gate = new Gate() {
                    @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) { return io.zmux.seal.Resolution.of(HP.psk()); }
                    @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { return null; }
                    @Override public Object commit(io.zmux.seal.CommitRequest request, SocketAddress src) throws Exception { return row.commit().call(); }
                };
                var admitted = new CopyOnWriteArrayList<Object>();
                var abandoned = new CopyOnWriteArrayList<CarrierIdentity>();
                var lc = ListenerConfig.builder().session(cfg).sessionConfig(request -> {
                    admitted.add(request.identity().admitted().orElseThrow());
                    if (!row.select()) throw new io.zmux.seal.RefusalException(9, "over quota");
                    return null;
                }).onAbandon((id, cause) -> abandoned.add(id))
                        .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE)
                                .allowRecordMode((carrier, m, peer) -> row.mode()).build())).build();
                try (var listener = Zmux.listener(lc)) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                    var pipe = establish(pair[0], client().build());
                    SessionError why;
                    try (var client = Zmux.start(pipe, Role.CLIENT, cfg)) {
                        why = client.awaitClosed(WAIT);
                    } catch (SessionClosedException closed) {
                        why = closed.error();
                    }
                    if (row.code() < 0) assertEquals(new SessionError.ApplicationClosed(9, "over quota", true), why, row.name());
                    else assertEquals(row.code(), assertInstanceOf(SessionError.TransportClosed.class, why, row.name()).code(), row.name());
                    assertEquals(1, listener.stats().rejected(), row.name());
                    assertEquals(row.abandoned() ? 1 : 0, abandoned.size(), row.name());
                    if (row.abandoned()) assertEquals("value", assertInstanceOf(io.zmux.seal.Peer.class, admitted.getFirst()).value());
                    else assertTrue(admitted.isEmpty(), "no session was selected");
                }
            }
        }
    }

    /** A listener whose message 2 carries len bytes of application data; a refused handshake closes the carrier. */
    private static ListenerConfig withAppData(ZmuxConfig cfg, int len) {
        var server = ServerConfig.builder(gate(null)).staticKey(NODE).noMaxAppData()
                .appData((m, peer) -> java.util.concurrent.CompletableFuture.completedFuture(java.util.Optional.of(new byte[len]))).build();
        return ListenerConfig.builder().session(cfg).rejection(RejectInfo.Action.CLOSE).inboundTransform(Seal.server(server)).build();
    }

    /** The largest application data of message 2 the handshake accepts, measured: message 2 is then at the floor, and no first bytes fit beside it. */
    static int largestAppData(ZmuxConfig cfg, Profile profile) throws Exception {
        int fits = 0;
        int over = 8192 + 1; // the handshake message floor
        while (over - fits > 1) {
            int mid = (fits + over) >>> 1;
            try (var listener = Zmux.listener(withAppData(cfg, mid))) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                try {
                    establish(pair[0], client().allowedProfiles(profile).noMaxAppData().build());
                    fits = mid;
                } catch (Exception refused) {
                    over = mid;
                }
            }
        }
        return fits;
    }

    /** Profiles 1 and 3 where the first bytes do not fit in message 2: they follow the handshake as the carrier's first record. */
    @Test void parametersThatDoNotFitInMessage2FollowTheHandshake() throws Exception {
        for (Profile profile : List.of(Profile.XXHFS_PSK0_CHACHA, Profile.XXHFS_PSK0_AES)) {
            try (EventLoops loops = EventLoops.create(2)) {
                var cfg = sessions(loops).build();
                try (var listener = Zmux.listener(withAppData(cfg, largestAppData(cfg, profile)))) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                    var pipe = establish(pair[0], client().allowedProfiles(profile).noMaxAppData().build());
                    assertNull(io.zmux.internal.loop.PipeIoAccess.get().records(pipe).firstBytes());
                    try (var client = Zmux.start(pipe, Role.CLIENT, cfg); var peer = listener.accept(WAIT)) {
                        assertNotNull(peer);
                        echo(client, peer);
                    }
                }
            }
        }
    }

    private static Gate committing(java.util.concurrent.Callable<Object> commit) {
        return new Gate() {
            @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) { return io.zmux.seal.Resolution.of(HP.psk()); }
            @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { return null; }
            @Override public Object commit(io.zmux.seal.CommitRequest request, SocketAddress src) throws Exception { return commit.call(); }
        };
    }

    /** How the session that a client opens on an established pipe ends. */
    private static SessionError ending(PipeIo pipe, ZmuxConfig cfg) throws Exception {
        try (var c = Zmux.start(pipe, Role.CLIENT, cfg)) { return c.awaitClosed(WAIT); }
        catch (SessionClosedException closed) { return closed.error(); }
    }

    private static void registered(CarrierIdentity id) {
        assertNotNull(id, "the host releases what its commit registered");
        assertEquals("registered", assertInstanceOf(io.zmux.seal.Peer.class, id.admitted().orElseThrow()).value());
    }

    /**
     * A listener that closes while the gate commits interrupts it and ends the client at once; what the gate then
     * returns is a new session that accept never returns, and what it throws is none.
     */
    @Test void aCommitThatOutlivesItsListenerIsAbandonedByItsResult() throws Exception {
        for (boolean accepts : new boolean[] {true, false}) {
            try (EventLoops loops = EventLoops.create(2)) {
                var cfg = sessions(loops).build();
                var entered = new CountDownLatch(1);
                var interrupted = new CountDownLatch(1);
                var result = new CountDownLatch(1);
                var abandoned = new java.util.concurrent.LinkedBlockingQueue<CarrierIdentity>();
                var done = new CompletableFuture<PipeIo>();
                var seal = Seal.server(ServerConfig.builder(committing(() -> {
                    entered.countDown();
                    try { new CountDownLatch(1).await(); }
                    catch (InterruptedException stopped) { interrupted.countDown(); }
                    result.await();
                    if (!accepts) throw new IllegalStateException("rolled back");
                    return "registered";
                })).staticKey(NODE).build());
                var lc = ListenerConfig.builder().session(cfg).onAbandon((id, cause) -> abandoned.add(id))
                        .inboundTransform((p, ctx) -> {
                            var stage = seal.transform(p, ctx);
                            return stage.whenComplete((r, e) -> {
                                if (e == null) done.complete(r); else done.completeExceptionally(e);
                            });
                        }).build();
                var listener = Zmux.listener(lc);
                try {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                    var pipe = establish(pair[0], client().build());
                    assertTrue(entered.await(10, TimeUnit.SECONDS));
                    listener.close();
                    var why = assertInstanceOf(SessionError.TransportClosed.class, ending(pipe, cfg));
                    assertEquals(io.zmux.internal.wire.TransportError.NO_ERROR, why.code());
                    assertTrue(interrupted.await(10, TimeUnit.SECONDS), "the commit learns of the close");
                    assertEquals(1, listener.stats().refused());
                    assertTrue(abandoned.isEmpty(), "the commit has not decided");
                    result.countDown();
                    if (accepts) {
                        registered(abandoned.poll(10, TimeUnit.SECONDS));
                        done.get(10, TimeUnit.SECONDS);
                    } else assertThrows(java.util.concurrent.ExecutionException.class, () -> done.get(10, TimeUnit.SECONDS));
                    SessionTestSupport.awaitTurns(2, loops.next(), loops.next());
                    assertTrue(abandoned.isEmpty());
                    assertEquals(1, listener.stats().refused());
                } finally {
                    result.countDown();
                    listener.close();
                }
            }
        }
    }

    /** A session whose limits do not take what its handshake paid is refused before it has the carrier: the client is told. */
    @Test void aSessionThatTakesNoHandshakePaymentRefusesTheClient() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = sessions(loops).build();
            var strict = sessions(loops).shaping(ShapingConfig.builder().limits(io.zmux.shaping.ShapingLimits.defaults().withPadding(false)).build()).build();
            var abandoned = new java.util.concurrent.LinkedBlockingQueue<Throwable>();
            var server = ServerConfig.builder(committing(() -> "registered")).staticKey(NODE)
                    .shaper(v -> new io.zmux.carrier.HandshakeShaper.UnitPlan(2000, 0, 0, null)).build();
            var lc = ListenerConfig.builder().session(cfg).sessionConfig(r -> strict).onAbandon((id, cause) -> abandoned.add(cause))
                    .inboundTransform(Seal.server(server)).build();
            try (var listener = Zmux.listener(lc)) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                var why = ending(establish(pair[0], client().build()), cfg);
                assertTrue(assertInstanceOf(SessionError.TransportClosed.class, why).isConnectionRefused());
                assertEquals("bootstrap handshake exceeds shaping profile", abandoned.poll(10, TimeUnit.SECONDS).getMessage());
                assertTrue(abandoned.isEmpty());
                assertEquals(1, listener.stats().rejected());
            }
        }
    }

    /** A layer over a committed carrier that breaks it: the client and the host both learn of the end. */
    @Test void aCommittedCarrierThatALayerBreaksIsAbandoned() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = sessions(loops).build();
            var abandoned = new java.util.concurrent.LinkedBlockingQueue<CarrierIdentity>();
            var seal = Seal.server(ServerConfig.builder(committing(() -> "registered")).staticKey(NODE).build());
            var lc = ListenerConfig.builder().session(cfg).onAbandon((id, cause) -> abandoned.add(id))
                    .inboundTransform((p, ctx) -> seal.transform(p, ctx).thenApply(r -> PipeIo.of(r.reader(), PipeIo.NO_WRITER).withFraming(r.framing()))).build();
            try (var listener = Zmux.listener(lc)) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                var why = ending(establish(pair[0], client().build()), cfg);
                assertTrue(assertInstanceOf(SessionError.TransportClosed.class, why).isConnectionRefused());
                registered(abandoned.poll(10, TimeUnit.SECONDS));
                assertEquals(1, listener.stats().setupFailures());
                assertTrue(abandoned.isEmpty());
            }
        }
    }

    /** Commit is the last fallible step: a commit that outlasts the handshake deadline still accepts the carrier. */
    @Test void aCommittedCarrierIsNeverRefusedAfterwards() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            Duration bound = Duration.ofMillis(300);
            var clock = new ManualClock();
            var cfg = sessions(loops).build();
            var committed = new java.util.concurrent.atomic.AtomicInteger();
            Gate gate = new Gate() {
                @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) { return io.zmux.seal.Resolution.of(HP.psk()); }
                @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest request, SocketAddress src) {
                    clock.advance(bound.multipliedBy(3)); // the listener's handshake deadline passes meanwhile
                    committed.incrementAndGet();
                    return "committed";
                }
            };
            var rejected = new CompletableFuture<RejectInfo>();
            var lc = ListenerConfig.builder().session(sessions(loops)
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build()).limits(ListenerLimits.builder().handshakeTimeout(bound).build()).onReject(rejected::complete)
                    .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE).build())).build();
            try (var listener = Zmux.listener(lc)) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                var pipe = establish(pair[0], client().build());
                try (var client = Zmux.start(pipe, Role.CLIENT, cfg); var server = listener.accept(WAIT)) {
                    assertNotNull(server, "a committed carrier was refused: " + rejected.getNow(null));
                    assertEquals(1, committed.get());
                    var stream = client.openBi(Preamble.EMPTY);
                    stream.write(new byte[] {42});
                    stream.finish();
                    assertArrayEquals(new byte[] {42}, server.acceptBi().inputStream().readAllBytes());
                    assertEquals(0, listener.stats().timedOut());
                }
            }
        }
    }

    /** An all-zero scalar is no key: refused where it is made, and a Resolution naming such a key is gate_error. */
    @Test void allZeroStaticKeysAreRefused() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> StaticKey.fromScalar(new byte[32]));
        byte[] seed = new byte[32];
        Arrays.fill(seed, (byte) 9);
        StaticKey closed = StaticKey.fromScalar(seed);
        closed.close(); // its scalar is zeroed
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.builder(gate(null)).staticKey(closed).build());
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = sessions(loops).build();
            Gate gate = new Gate() {
                @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) { return new io.zmux.seal.Resolution(HP.psk(), closed); }
                @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest request, SocketAddress src) { return "ok"; }
            };
            var rejected = new CompletableFuture<RejectInfo>();
            var lc = ListenerConfig.builder().session(cfg).onReject(rejected::complete)
                    .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE).build())).build();
            try (var listener = Zmux.listener(lc)) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                assertThrows(Exception.class, () -> establish(pair[0], client().build()));
                var info = rejected.get(5, TimeUnit.SECONDS);
                assertEquals("gate_error", info.reason());
                assertTrue(info.error().getCause().getMessage().contains("closed"), "the cause tells a closed key apart");
            }
        }
    }

    /** The listener's rejection of one server-side handshake, and the thread that ran its Gate's resolution. */
    private record Refused(RejectInfo info, Thread resolver) {}

    private static Refused refusedResolve(java.util.concurrent.Callable<io.zmux.seal.Resolution> resolve) throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = sessions(loops).build();
            var resolver = new java.util.concurrent.atomic.AtomicReference<Thread>();
            Gate gate = new Gate() {
                @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) throws Exception {
                    resolver.set(Thread.currentThread());
                    return resolve.call();
                }
                @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest request, SocketAddress src) { return "ok"; }
            };
            var rejected = new CompletableFuture<RejectInfo>();
            var lc = ListenerConfig.builder().session(cfg).onReject(rejected::complete)
                    .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE).build())).build();
            try (var listener = Zmux.listener(lc)) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                assertThrows(Exception.class, () -> establish(pair[0], client().handshakeTimeout(Duration.ofSeconds(2)).build()));
                return new Refused(rejected.get(5, TimeUnit.SECONDS), resolver.get());
            }
        }
    }

    /**
     * A Resolution is checked in one place before message 2: a static key with an all-zero scalar is gate_error with
     * a cause that says so, and a pre-shared key of the wrong length is refused where the Resolution is made, which
     * a Gate reports as gate_error.
     */
    @Test void aResolutionIsGateErrorWithItsCause() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> io.zmux.seal.Resolution.of(new byte[16]));
        var shortPsk = refusedResolve(() -> io.zmux.seal.Resolution.of(new byte[16])).info();
        assertEquals("gate_error", shortPsk.reason());
        assertTrue(shortPsk.error().getCause().getMessage().contains("pre-shared key"), String.valueOf(shortPsk.error().getCause()));
    }

    /** A Resolve cut short by an interrupt reports the timeout, not gate_error, and keeps the thread's interrupt. */
    @Test void anInterruptedResolveIsTheTimeout() throws Exception {
        var refused = refusedResolve(() -> { throw new InterruptedException("cancelled"); });
        assertEquals("timeout", refused.info().reason());
        assertTrue(refused.resolver().isInterrupted(), "the interrupt flag was cleared");
    }

    /** A null domain derives as the empty one. */
    @Test void aNullDomainIsTheEmptyOne() throws Exception {
        assertEquals(HandlePsk.derive(SECRET, new byte[0], null), HandlePsk.derive(SECRET, null, null));
    }

    /** The listener's own logger takes its warnings; the session's sees none of them. */
    @Test void theListenerLogsToItsOwnLogger() throws Exception {
        List<String> listener = new CopyOnWriteArrayList<>(), session = new CopyOnWriteArrayList<>();
        var logged = new CountDownLatch(1);
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).hooks(Hooks.builder().logger(recorder(session::add)).build()).build();
            var lc = ListenerConfig.builder().session(cfg).logger(recorder(message -> {
                        listener.add(message);
                        logged.countDown();
                    }))
                    .onReject(i -> { throw new IllegalStateException("host failure"); })
                    .inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                var f = Seal.establish(tcp(l.localAddress()), client().psk(new byte[16], new byte[32]).handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS));
                assertTrue(logged.await(5, TimeUnit.SECONDS), "the listener must log the callback failure");
            }
        }
        assertEquals(List.of("the listener's onReject failed"), listener);
        assertEquals(List.of(), session);
    }

    static LogSink recorder(Consumer<String> into) {
        return (level, message, error) -> into.accept(message);
    }

    @Test void establishThenJoinOverTcpWithTheHostValue() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = sessions(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any())) {
                PipeIo p = establish(tcp(l.localAddress()), client().build());
                Peer serverPeer = Seal.peerOf(p).orElseThrow();
                assertArrayEquals(NODE.publicKey(), serverPeer.staticKey());
                assertEquals(Principal.NODE_KEY, serverPeer.verdict().principal().type());
                // The Peer's principal is the verdict's: a pin names the node by the KeyId of its key.
                assertArrayEquals(io.zmux.seal.KeyId.of(io.zmux.seal.KeyAlg.X25519, NODE.publicKey()), serverPeer.verdict().principal().bytes());
                try (var c = Zmux.start(p, Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    assertEquals(RecordMode.SEALED, c.info().weakestRecordMode());
                    assertEquals(RecordMode.SEALED, s.info().weakestRecordMode());
                    Peer peer = (Peer) s.admitted().orElseThrow();
                    assertEquals("committed", peer.value());
                    echo(c, s);
                    ZmuxPipe joined = c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    assertTrue(joined.id().value() > 0);
                    assertEquals(RecordMode.SEALED, joined.stats().orElseThrow().recordMode());
                    echo(c, s);
                }
            }
        }
    }

    @Test void bothProfilesAndCiphersHoldAcrossTheHandshake() throws Exception {
        for (Profile profile : List.of(Profile.XXHFS_PSK0_CHACHA, Profile.XXHFS_PSK0_AES)) {
            try (EventLoops loops = EventLoops.create(1)) {
                ZmuxConfig cfg = sessions(loops).build();
                try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any());
                     var c = Zmux.start(establish(tcp(l.localAddress()), client().allowedProfiles(profile).build()), Role.CLIENT, cfg);
                     var s = l.accept(WAIT)) {
                    assertEquals(profile, ((Peer) s.admitted().orElseThrow()).profile());
                    echo(c, s);
                }
            }
        }
    }

    /** A client chooses a Profile with a pre-shared key by default; every Profile holds when the host lists it. */
    @Test void clientsDefaultToHybridAndEveryProfileHolds() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any());
                 var c = Zmux.start(establish(tcp(l.localAddress()), client().build()), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                Profile p = ((Peer) s.admitted().orElseThrow()).profile();
                assertTrue(p == Profile.XXHFS_PSK0_CHACHA || p == Profile.XXHFS_PSK0_AES, p.toString());
                echo(c, s);
            }
            var server = ServerConfig.builder(gate(null)).staticKey(NODE).acceptedProfiles(Profile.values()).handshakeLimits(new io.zmux.seal.HandshakeLimits(2, 1)).build();
            for (Profile profile : Profile.values()) {
                var b = client().allowedProfiles(profile);
                if (!profile.isPskBased()) b.psk(null, null);
                try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(server)).build()).serve(NetworkTest.any());
                     var c = Zmux.start(establish(tcp(l.localAddress()), b.build()), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    assertEquals(profile, ((Peer) s.admitted().orElseThrow()).profile());
                    echo(c, s);
                }
            }
        }
    }

    /** A server takes 1 and 3 by default, the Profiles without a pre-shared key when listed, and exactly its list. */
    @Test void serverProfilePolicy() throws Exception {
        record Case(String name, Profile client, ServerConfig server, String refused) {}
        var cases = List.of(
                new Case("no-psk-hybrid-off-by-default", Profile.XXHFS_CHACHA, ServerConfig.builder(gate(null)).staticKey(NODE).build(), "profile_disabled"),
                new Case("no-psk-hybrid-allowed", Profile.XXHFS_AES, ServerConfig.builder(gate(null)).staticKey(NODE).acceptedProfiles(Profile.XXHFS_AES).handshakeLimits(new io.zmux.seal.HandshakeLimits(2, 1)).build(), null),
                new Case("psk-by-default", Profile.XXHFS_PSK0_AES, ServerConfig.builder(gate(null)).staticKey(NODE).build(), null),
                new Case("allowed-list", Profile.XXHFS_PSK0_AES, ServerConfig.builder(gate(null)).staticKey(NODE).acceptedProfiles(Profile.XXHFS_PSK0_CHACHA).build(), "profile_disabled"));
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            for (Case k : cases) {
                var rejected = new CompletableFuture<RejectInfo>();
                var lc = ListenerConfig.builder().session(cfg).onReject(i -> rejected.complete(i)).inboundTransform(Seal.server(k.server())).build();
                var b = client().allowedProfiles(k.client()).handshakeTimeout(Duration.ofSeconds(5));
                if (!k.client().isPskBased()) b.psk(null, null);
                try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                    var f = Seal.establish(tcp(l.localAddress()), b.build()).toCompletableFuture();
                    if (k.refused() != null) {
                        assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS), k.name());
                        var refusal = rejected.get(30, TimeUnit.SECONDS);
                        assertEquals(k.refused(), refusal.reason(), k.name());
                        assertEquals(k.client().value(), refusal.profile(), k.name());
                    } else {
                        try (var c = Zmux.start(f.get(10, TimeUnit.SECONDS), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                            echo(c, s);
                        }
                    }
                }
            }
        }
        var f = Seal.establish(MemoryPipe.pair(Framing.BYTE_STREAM)[0], client().allowedProfiles(Profile.XXHFS_CHACHA).build()).toCompletableFuture();
        var e = assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS));
        assertEquals(SecureCarrierException.Kind.INVALID_CONFIG, ((SecureCarrierException) e.getCause()).kind());
    }

    /** Gate.commit gets the Handle and the client's whole Peer: credential, verdict, application data and the PQ facts. */
    @Test void theCommitSeesTheWholePeer() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            var seen = new java.util.concurrent.atomic.AtomicReference<io.zmux.seal.CommitRequest>();
            Gate base = gate(null);
            Gate recording = new Gate() {
                @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) throws Exception { return base.resolve(h, src); }
                @Override public Credential credential(byte[] h, io.zmux.seal.Profile p, byte[] keyId, SocketAddress src) { return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest a, SocketAddress src) { seen.set(a); return "value"; }
            };
            Object mine = new Object();
            var sc = ServerConfig.builder(recording).staticKey(NODE).anchor(in -> new io.zmux.seal.VerifyVerdict(new Principal(9, new byte[] {9}), null, mine)).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(sc)).build()).serve(NetworkTest.any())) {
                Credential cred = new Credential(5, new byte[] {1, 2});
                PipeIo p = establish(tcp(l.localAddress()), client().credential(cred)
                        .appData((m, peer) -> java.util.concurrent.CompletableFuture.completedFuture(java.util.Optional.of(new byte[] {(byte) m}))).build());
                try (var unused = Zmux.start(p, Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    var a = seen.get();
                    assertArrayEquals(HP.handle(), a.handle());
                    Peer peer = a.peer();
                    assertEquals(5, peer.credential().type());
                    assertArrayEquals(new byte[] {1, 2}, peer.credential().data());
                    assertEquals(9, peer.verdict().principal().type());
                    assertSame(mine, peer.verdict().value());
                    assertEquals(List.of(1, 3), peer.appData().stream().map(io.zmux.seal.AppData::message).toList());
                    assertTrue(peer.pqConfidential());
                    assertFalse(peer.pqAuthenticated());
                    assertNull(peer.value());
                    // The session's host value is the same Peer with the commit's value.
                    Peer admitted = (Peer) s.admitted().orElseThrow();
                    assertEquals("value", admitted.value());
                    assertSame(mine, admitted.verdict().value());
                }
            }
        }
    }

    @Test void aPinOfAnotherKeyIdFailsBeforeAnythingOfTheClientIsWritten() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any())) {
                var f = Seal.establish(tcp(l.localAddress()), client().anchor(new PinAnchor(new byte[io.zmux.seal.KeyId.LEN])).build()).toCompletableFuture();
                var e = assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS));
                var failed = assertInstanceOf(CredentialsFailedException.class, e.getCause());
                assertEquals("credentials failed: the verifier rejected the peer", failed.getMessage());
                assertEquals("verify rejected: key not pinned", assertInstanceOf(VerifyRejectedException.class, failed.getCause()).getMessage());
            }
        }
    }

    @Test void aClientWhoseVerifierIsUnavailableFailsAsCredentialsFailed() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any())) {
                Anchor down = in -> { throw new VerifyUnavailableException("store down", null); };
                var f = Seal.establish(tcp(l.localAddress()), client().anchor(down).build()).toCompletableFuture();
                var e = assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS));
                var failed = assertInstanceOf(CredentialsFailedException.class, e.getCause());
                assertInstanceOf(VerifyUnavailableException.class, failed.getCause());
            }
        }
    }

    @Test void aServerWithoutACredentialIsJudgedOnItsKeyAlone() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            List<Credential> seen = new CopyOnWriteArrayList<>();
            Anchor recording = in -> {
                seen.add(in.credential());
                return new VerifyVerdict(new Principal(Principal.NODE_KEY, in.peerStatic()));
            };
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any())) {
                establish(tcp(l.localAddress()), client().anchor(recording).build());
                assertEquals(1, seen.size());
                assertNull(seen.getFirst());
            }
            // A sender does not send type 0: the handshake ends there, with nothing of it on the wire.
            var zero = new Credential(0, new byte[] {1});
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(zero)).staticKey(NODE).build())).build()).serve(NetworkTest.any())) {
                var f = Seal.establish(tcp(l.localAddress()), client().anchor(recording).handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS));
                assertEquals(0, l.stats().sessions());
            }
        }
    }

    /** Both verifier failure modes follow the configured rejection policy. */
    @Test void aServerAnchorRejectsOrIsUnavailable() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            Credential mine = new Credential(9, new byte[] {4, 2});
            for (String verdict : List.of("pass", "reject", "unavailable")) {
                var reasons = new java.util.concurrent.LinkedBlockingQueue<RejectInfo>();
                List<VerifyInput> seen = new CopyOnWriteArrayList<>();
                var refusal = new VerifyRejectedException("unknown client");
                Anchor anchor = in -> {
                    seen.add(in);
                    return switch (verdict) {
                        case "reject" -> throw refusal;
                        case "unavailable" -> throw new VerifyUnavailableException("store down", null);
                        default -> new VerifyVerdict(new Principal(Principal.NODE_KEY, in.peerStatic()));
                    };
                };
                var sc = ServerConfig.builder(gate(null)).staticKey(NODE).anchor(anchor).localContext("edge").build();
                var lc = ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(sc))
                        .onReject(reasons::add).rejection(RejectInfo.Action.STALL).build();
                try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                    var pipe = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var handled = l.adapter().handle(pipe[1], JoinHint.inBand(TestAddr.peer("client")));
                    var f = Seal.establish(pipe[0], client().credential(mine).handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                    PipeIo p = f.get(10, TimeUnit.SECONDS); // the client is done after message 3
                    if (verdict.equals("pass")) {
                        try (var unused = Zmux.start(p, Role.CLIENT, cfg); var srv = l.accept(WAIT)) {
                            assertEquals(Principal.NODE_KEY, ((Peer) srv.admitted().orElseThrow()).verdict().principal().type());
                        }
                    } else {
                        RejectInfo info = reasons.poll(5, TimeUnit.SECONDS);
                        assertNotNull(info);
                        if (verdict.equals("reject")) {
                            assertEquals("credentials_failed", info.reason());
                            var failed = assertInstanceOf(CredentialsFailedException.class, info.error().getCause());
                            assertEquals(CredentialsFailedException.Detail.VERIFIER, failed.detail());
                            assertSame(refusal, failed.getCause());
                        } else {
                            assertEquals("verifier_unavailable", info.reason());
                            assertInstanceOf(VerifyUnavailableException.class, info.error().getCause());
                        }
                        var applied = new CompletableFuture<Void>();
                        assertTrue(loops.next().tryExecute(() -> applied.complete(null)));
                        applied.get(5, TimeUnit.SECONDS);
                        assertFalse(handled.closed().isDone(), "the fixed policy holds the carrier");
                        assertEquals(0, l.stats().setupFailures());
                        assertEquals(0, l.stats().sessions());
                    }
                    assertEquals(1, seen.size());
                    assertEquals(io.zmux.Role.CLIENT, seen.getFirst().role());
                    assertEquals(9, seen.getFirst().credential().type());
                    assertEquals("edge", seen.getFirst().localContext());
                }
                assertTrue(reasons.isEmpty());
            }
        }
    }

    /** The Handle chooses the server key: the client pinning that key connects, and the Gate and Peer name its KeyId. */
    @Test void aHandlesResolutionChoosesTheStaticKey() throws Exception {
        byte[] seed = new byte[32];
        Arrays.fill(seed, (byte) 9);
        try (EventLoops loops = EventLoops.create(2); StaticKey other = StaticKey.fromScalar(seed)) {
            ZmuxConfig cfg = sessions(loops).build();
            byte[] expected = io.zmux.seal.KeyId.staticKeyId(other.publicKey());
            List<byte[]> credentialKeys = new CopyOnWriteArrayList<>();
            List<byte[]> peerKeys = new CopyOnWriteArrayList<>();
            Gate gate = new Gate() {
                @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) {
                    return Arrays.equals(h, HP.handle()) ? new io.zmux.seal.Resolution(HP.psk(), other) : null;
                }
                @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { credentialKeys.add(keyId); return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest a, SocketAddress src) { peerKeys.add(a.peer().staticKeyId()); return "ok"; }
            };
            // The default key is absent: only the Handle's Resolution supplies one.
            var server = ServerConfig.builder(gate).build();
            assertNull(server.staticKey());
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(server)).build()).serve(NetworkTest.any())) {
                var pinned = ClientConfig.builder().anchor(new PinAnchor(io.zmux.seal.KeyId.of(io.zmux.seal.KeyAlg.X25519, other.publicKey())))
                        .psk(HP.handle(), HP.psk()).build();
                try (var c = Zmux.start(establish(tcp(l.localAddress()), pinned), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    echo(c, s);
                }
                assertEquals(1, peerKeys.size());
                assertArrayEquals(expected, peerKeys.getFirst());
                assertTrue(credentialKeys.stream().allMatch(k -> Arrays.equals(expected, k)));
                // The client pinning the default key does not match this Handle's key.
                var wrong = client().handshakeTimeout(Duration.ofSeconds(5)).build();
                assertThrows(ExecutionException.class, () -> Seal.establish(tcp(l.localAddress()), wrong).toCompletableFuture().get(10, TimeUnit.SECONDS));
            }
        }
    }

    /** A server without a default key cannot accept a Profile that has no Handle to choose a key by. */
    @Test void aKeylessServerNeedsAPskProfile() {
        var gate = gate(null);
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.builder(gate).acceptedProfiles(Profile.XXHFS_CHACHA).build());
    }

    @Test void profilesWithoutAKeyAreAcceptedOnlyWhenListed() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            List<String> reasons = new CopyOnWriteArrayList<>();
            List<Profile> asked = new CopyOnWriteArrayList<>();
            Gate gate = new Gate() {
                @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) { return null; }
                @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { asked.add(p); return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest a, SocketAddress src) { return "ok"; }
            };
            var anonymous = ClientConfig.builder().anchor(new PinAnchor(io.zmux.seal.KeyId.of(io.zmux.seal.KeyAlg.X25519, NODE.publicKey()))).allowedProfiles(Profile.XXHFS_CHACHA)
                    .handshakeTimeout(Duration.ofSeconds(5)).build();
            var refused = new CountDownLatch(2);
            var byDefault = ListenerConfig.builder().session(cfg).onReject(i -> {
                        reasons.add(i.reason());
                        refused.countDown();
                    })
                    .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE).build())).build();
            try (var l = Zmux.listener(byDefault).serve(NetworkTest.any())) {
                var f = Seal.establish(tcp(l.localAddress()), anonymous).toCompletableFuture();
                var e = assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS));
                assertInstanceOf(NoReplyException.class, e.getCause());
                // An unknown Handle on the default Profiles.
                var g = Seal.establish(tcp(l.localAddress()), client().handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                assertInstanceOf(NoReplyException.class, assertThrows(ExecutionException.class, () -> g.get(10, TimeUnit.SECONDS)).getCause());
                assertTrue(refused.await(5, TimeUnit.SECONDS), reasons::toString);
                assertEquals(List.of("profile_disabled", "unknown_handle"), reasons);
            }
            var listed = ListenerConfig.builder().session(cfg)
                    .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE).acceptedProfiles(Profile.XXHFS_CHACHA).handshakeLimits(new io.zmux.seal.HandshakeLimits(2, 1)).build())).build();
            try (var l = Zmux.listener(listed).serve(NetworkTest.any())) {
                assertEquals(Profile.XXHFS_CHACHA, Seal.peerOf(establish(tcp(l.localAddress()), anonymous)).orElseThrow().profile());
                assertEquals(List.of(Profile.XXHFS_CHACHA), asked);
            }
        }
    }

    @Test void aFailingGateIsAGateError() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            List<RejectInfo> reasons = new CopyOnWriteArrayList<>();
            var failure = new Exception("down");
            Gate gate = new Gate() {
                @Override public io.zmux.seal.Resolution resolve(byte[] h, SocketAddress src) throws Exception { throw failure; }
                @Override public Credential credential(byte[] h, Profile p, byte[] keyId, SocketAddress src) { return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest a, SocketAddress src) { return "ok"; }
            };
            var refused = new CountDownLatch(1);
            var lc = ListenerConfig.builder().session(cfg).onReject(i -> {
                        reasons.add(i);
                        refused.countDown();
                    })
                    .inboundTransform(Seal.server(ServerConfig.builder(gate).staticKey(NODE).build())).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                var f = Seal.establish(tcp(l.localAddress()), client().handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                assertInstanceOf(NoReplyException.class, assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS)).getCause());
                assertTrue(refused.await(5, TimeUnit.SECONDS), reasons::toString);
                assertEquals(1, reasons.size());
                assertEquals("gate_error", reasons.getFirst().reason());
                assertSame(failure, reasons.getFirst().error().getCause());
            }
        }
    }

    @Test void oversizedHandshakeTimeoutStillTransfersCarrierOwnership() throws Exception {
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        var started = new java.util.concurrent.CompletableFuture<Void>();
        var closed = new java.util.concurrent.CompletableFuture<Void>();
        var reader = new io.zmux.carrier.PipeReader() {
            @Override public void start(Sink sink) {
                pair[0].reader().start(sink);
                started.complete(null);
            }

            @Override public void close() {
                pair[0].reader().close();
                closed.complete(null);
            }
        };
        var io = PipeIo.of(reader, pair[0].writer()).withLabel("memory");
        var handshake = Seal.establish(io, client().handshakeTimeout(Duration.ofSeconds(Long.MAX_VALUE)).build())
                .toCompletableFuture();
        try {
            started.get(5, TimeUnit.SECONDS);
            assertFalse(handshake.isDone());
        } finally {
            handshake.cancel(true);
        }
        closed.get(5, TimeUnit.SECONDS);
    }

    @Test void aHandleWithoutAKeyIsNamed() throws Exception {
        var f = Seal.establish(MemoryPipe.pair(Framing.BYTE_STREAM)[0], client().psk(HP.handle(), null).build()).toCompletableFuture();
        var e = assertInstanceOf(SecureCarrierException.class, assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS)).getCause());
        assertEquals("invalid_config: Handle set without a pre-shared key", e.getMessage());
    }

    @Test void refusalsGoToOnRejectAndNothingIsWritten() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).build();
            List<RejectInfo> rejected = new CopyOnWriteArrayList<>();
            var refused = new CountDownLatch(4);
            var lc = ListenerConfig.builder().session(cfg).onReject(i -> {
                        rejected.add(i);
                        refused.countDown();
                    })
                    .inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                // A wrong key: a Hello the Noise AEAD refuses.
                byte[] other = new byte[32];
                Arrays.fill(other, (byte) 9);
                var f = Seal.establish(tcp(l.localAddress()), client().psk(HP.handle(), other).handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                assertInstanceOf(NoReplyException.class, assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS)).getCause());
                // A bad first byte, and a plain session where an Establish is required.
                for (byte[] first : List.of(new byte[] {7, 0, 0, 0}, new byte[] {0x40, 0x10, (byte) 0xff, 0, 0, 0})) {
                    try (SocketChannel ch = SocketChannel.open(l.localAddress())) {
                        ch.write(ByteBuffer.wrap(first));
                        assertEquals(0, readToEnd(ch));
                    }
                }
                // A Trusted Hello on a server that takes only Sealed.
                var t = Seal.establish(tcp(l.localAddress()), client().mode(RecordMode.TRUSTED).handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                assertThrows(ExecutionException.class, () -> t.get(10, TimeUnit.SECONDS));
                assertTrue(refused.await(5, TimeUnit.SECONDS), rejected::toString);
                var reasons = new ArrayList<String>();
                for (RejectInfo i : rejected) reasons.add(i.reason());
                assertEquals(List.of("auth", "unknown_profile", "unknown_profile", "record_mode"), reasons);
                assertEquals(1, rejected.getFirst().profile() == 0 ? 0 : 1, "the Hello's profile");
                assertEquals(RecordMode.TRUSTED, rejected.get(3).recordMode());
                assertEquals(0, l.stats().sessions());
            }
        }
    }

    /** A stall lasts the handshake timeout, not the first-record timeout. */
    @Test void aStalledCarrierEndsAtTheHandshakeTimeout() throws Exception {
        var clock = new ManualClock();
        var bound = Duration.ofMillis(1500);
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            var lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(bound).firstRecordTimeout(Duration.ofMillis(100)).build()).rejection(RejectInfo.Action.STALL)
                    .inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build();
            try (var l = Zmux.listener(lc)) {
                var carrier = GlobalBoundTest.handle(l, "client");
                carrier.send((byte) 7, (byte) 0, (byte) 0);
                SessionTestSupport.await(loops, () -> l.stats().rejected() == 1);
                stalls(loops, clock, carrier, bound);
            }
        }
    }

    @Test void boundOverTlsNeedsTheDeclarationOnBothEnds() throws Exception {
        TestTls.assumeExporter();
        TestTls.init();
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = sessions(loops).security(SecurityConfig.builder().allowRecordMode((c, m, p) -> true).build()).build();
            var server = ServerConfig.builder(gate(null)).staticKey(NODE).allowRecordMode((c, m, p) -> c.isSecure() && c.isFirstPipe()).build();
            var lc = ListenerConfig.builder().session(cfg).tls(TlsOptions.server(TestTls.server()).withSecure()).inboundTransform(Seal.server(server)).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                var tls = TlsOptions.client(TestTls.client(), "localhost");
                // Without the client's declaration nothing is sent.
                PipeIo plain = Zmux.dialTlsAsync(l.localAddress(), tls, DialOptions.from(cfg)).get(10, TimeUnit.SECONDS);
                var bad = assertThrows(ExecutionException.class, () -> establish0(plain, client().mode(RecordMode.BOUND).build()));
                assertEquals(SecureCarrierException.Kind.INVALID_CONFIG, ((SecureCarrierException) bad.getCause()).kind());
                PipeIo p = Zmux.dialTlsAsync(l.localAddress(), tls.withSecure(), DialOptions.from(cfg)).get(10, TimeUnit.SECONDS);
                assertTrue(p.isCarrierSecure());
                try (var c = Zmux.start(establish(p, client().mode(RecordMode.BOUND).build()), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    assertEquals(RecordMode.BOUND, c.info().weakestRecordMode());
                    assertEquals(RecordMode.BOUND, s.info().weakestRecordMode());
                    echo(c, s);
                    ZmuxPipe j = c.addPipe(Zmux.dialTls(l.localAddress(), tls.withSecure(), DialOptions.DEFAULT), PipeOptions.builder().recordMode(RecordMode.BOUND).build());
                    assertEquals(RecordMode.BOUND, j.stats().orElseThrow().recordMode());
                    echo(c, s);
                }
            }
        }
    }

    @Test void tls12WithoutFullHandshakeEvidenceDoesNotQualifyForBound() throws Exception {
        var context = javax.net.ssl.SSLContext.getInstance("TLSv1.2");
        TestTls.initializeClient(context);
        try (var loops = EventLoops.create(1)) {
            var cfg = sessions(loops).build();
            var lc = ListenerConfig.builder().session(cfg).tls(TlsOptions.server(TestTls.server()).withSecure()).build();
            try (var listener = Zmux.listener(lc).serve(NetworkTest.any())) {
                var tls = TlsOptions.client(context, "localhost").withSecure();
                PipeIo pipe = Zmux.dialTlsAsync(listener.localAddress(), tls, DialOptions.from(cfg)).get(5, TimeUnit.SECONDS);
                assertFalse(pipe.isCarrierSecure());
                var failure = assertThrows(ExecutionException.class, () -> establish0(pipe, client().mode(RecordMode.BOUND).build()));
                assertEquals(SecureCarrierException.Kind.INVALID_CONFIG,
                        assertInstanceOf(SecureCarrierException.class, failure.getCause()).kind());
            }
        }
    }

    private static PipeIo establish0(PipeIo p, ClientConfig c) throws Exception {
        return Seal.establish(p, c).toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    /** A Bound Hello on a carrier with another exporter value is auth: a third party terminates the carrier. */
    @Test void boundThroughAPartyWithAnotherExporterIsAuth() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).security(SecurityConfig.builder().allowRecordMode((c, m, p) -> true).build()).build();
            List<RejectInfo> rejected = new CopyOnWriteArrayList<>();
            var server = ServerConfig.builder(gate(null)).staticKey(NODE).allowRecordMode((c, m, p) -> true).build();
            var refused = new CountDownLatch(1);
            var lc = ListenerConfig.builder().session(cfg).onReject(i -> {
                rejected.add(i);
                refused.countDown();
            }).inboundTransform(Seal.server(server)).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(pair[1].withCapabilities(capabilitiesBuilder -> capabilitiesBuilder.exporter((a, b, n) -> new byte[n])).withCapabilities(capabilitiesBuilder -> capabilitiesBuilder.carrierSecure(true)), JoinHint.inBand(new InetSocketAddress("127.0.0.1", 1)));
                PipeIo near = pair[0].withCapabilities(capabilitiesBuilder -> capabilitiesBuilder.exporter((a, b, n) -> { byte[] o = new byte[n]; Arrays.fill(o, (byte) 1); return o; })).withCapabilities(capabilitiesBuilder -> capabilitiesBuilder.carrierSecure(true));
                var f = Seal.establish(near, client().mode(RecordMode.BOUND).handshakeTimeout(Duration.ofSeconds(5)).build()).toCompletableFuture();
                assertThrows(ExecutionException.class, () -> f.get(10, TimeUnit.SECONDS));
                assertTrue(refused.await(5, TimeUnit.SECONDS), rejected::toString);
                assertEquals("auth", rejected.getFirst().reason());
            }
        }
    }

    /** Carrier first bytes reach the session in order, before any later byte of the carrier. */
    @Test void carrierFirstBytesComeBeforeTheCarriersBytes() throws Exception {
        EstablishFirstBytes.run();
    }

    /** The responder vectors of negative.json with this name, as their steps. */
    @SuppressWarnings("unchecked")
    static List<java.util.Map<String, Object>> negativeSteps(String name) throws Exception {
        var all = (List<Object>) io.zmux.hosttest.Json.parse(java.nio.file.Files.readString(
                io.zmux.testutil.SpecFixtures.root().resolve("secure-carrier/vectors/negative.json")));
        for (Object o : all) {
            var c = (java.util.Map<String, Object>) o;
            if (name.equals(c.get("name"))) return (List<java.util.Map<String, Object>>) c.get("steps");
        }
        throw new AssertionError("no vector " + name);
    }

    private static ListenerConfig profile4(ZmuxConfig cfg, Duration handshake, HandshakeShaper shaper, Consumer<RejectInfo> onReject) {
        var server = ServerConfig.builder(gate(null)).staticKey(NODE).acceptedProfiles(Profile.XXHFS_CHACHA, Profile.XXHFS_AES)
                .handshakeLimits(new io.zmux.seal.HandshakeLimits(2, 1));
        if (shaper != null) server.shaper(shaper);
        return ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(handshake).build()).onReject(onReject).rejection(RejectInfo.Action.STALL)
                .inboundTransform(Seal.server(server.build())).build();
    }

    /** The refused carrier stays open, with nothing written, until left has passed on clock. Its loop is the only one. */
    private static void stalls(EventLoops loops, ManualClock clock, GlobalBoundTest.Fake carrier, Duration left) throws Exception {
        loops.next().advanceTimersForTests(0).get(); // the turn that counted the refusal has ended
        assertFalse(carrier.isClosed(), "stalled, not closed");
        clock.advance(left.minusNanos(1));
        loops.next().advanceTimersForTests(0).get();
        assertFalse(carrier.isClosed(), "stalled until the deadline");
        clock.advance(Duration.ofNanos(1));
        carrier.awaitClosed();
        assertEquals(0, carrier.written.get(), "nothing is written");
    }

    /** A Profile 4 or 5 Hello whose e is of low order or whose ek has a coefficient out of range is refused as kex: OnReject and a stall, no byte. */
    @Test void aBadKeyExchangeInTheHelloIsARefusal() throws Exception {
        var clock = new ManualClock();
        var bound = Duration.ofMillis(800);
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            var rejected = new java.util.concurrent.LinkedBlockingQueue<RejectInfo>();
            try (var l = Zmux.listener(profile4(cfg, bound, null, rejected::add))) {
                long count = 0;
                for (String n : List.of("low-order-initiator-ephemeral-no-psk", "encapsulation-key-coefficient-first-3329-no-psk",
                        "encapsulation-key-coefficient-last-4095-no-psk", "aes-low-order-ephemeral", "aes-encapsulation-key-invalid-no-psk")) {
                    var carrier = GlobalBoundTest.handle(l, n);
                    carrier.send(io.zmux.testutil.SpecFixtures.hex(negativeSteps(n).getFirst().get("wire")));
                    long refused = ++count;
                    SessionTestSupport.await(loops, () -> l.stats().rejected() == refused);
                    assertEquals("kex", java.util.Objects.requireNonNull(rejected.poll(10, TimeUnit.SECONDS), n).reason());
                    stalls(loops, clock, carrier, bound);
                }
                assertTrue(rejected.isEmpty());
                assertEquals(0, l.stats().timedOut());
                assertEquals(0, l.stats().sessions());
            }
        }
    }

    /** The same Hello is a timeout, not a refusal, when the deadline passes before it was judged, though its bytes came in time. */
    @Test void aHelloJudgedAfterTheDeadlineIsATimeout() throws Exception {
        var clock = new ManualClock();
        var bound = Duration.ofMillis(800);
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = sessions(loops).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            var rejected = new CopyOnWriteArrayList<RejectInfo>();
            // The reply is planned before the key exchange is checked.
            HandshakeShaper slow = view -> {
                clock.advance(bound);
                return new HandshakeShaper.UnitPlan(0, 0, 0, null);
            };
            try (var l = Zmux.listener(profile4(cfg, bound, slow, rejected::add))) {
                var carrier = GlobalBoundTest.handle(l, "late");
                carrier.send(io.zmux.testutil.SpecFixtures.hex(
                        negativeSteps("encapsulation-key-coefficient-first-3329-no-psk").getFirst().get("wire")));
                carrier.awaitClosed();
                SessionTestSupport.await(loops, () -> l.stats().timedOut() == 1);
                assertEquals(0, l.stats().rejected());
                assertEquals(0, carrier.written.get());
                assertTrue(rejected.isEmpty());
            }
        }
    }

    /** A message 3 that does not parse is a refusal (OnReject); a carrier that ends instead closes without one. */
    @Test void aBadFinishIsARefusalAndAnEndIsNot() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            // The listener's time stands still: what ends a carrier is its input.
            ZmuxConfig cfg = sessions(loops).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(new ManualClock().domain()).build()).build();
            List<RejectInfo> rejected = new CopyOnWriteArrayList<>();
            var steps = negativeSteps("encapsulation-key-coefficient-3328-valid");
            byte[] hello = io.zmux.testutil.SpecFixtures.hex(steps.getFirst().get("wire"));
            byte[] finish = io.zmux.testutil.SpecFixtures.hex(steps.get(2).get("wire"));
            var refused = new CountDownLatch(1);
            try (var l = Zmux.listener(profile4(cfg, Duration.ofSeconds(5), null, i -> {
                rejected.add(i);
                refused.countDown();
            })).serve(NetworkTest.any())) {
                try (SocketChannel ch = SocketChannel.open(l.localAddress())) {
                    ch.write(ByteBuffer.wrap(hello));
                    assertTrue(ch.read(ByteBuffer.allocate(1 << 16)) > 0, "the Reply");
                    ch.write(ByteBuffer.wrap(finish));
                    assertTrue(refused.await(5, TimeUnit.SECONDS), rejected::toString);
                    assertEquals(1, rejected.size());
                    assertEquals("malformed", rejected.getFirst().reason());
                }
                try (SocketChannel ch = SocketChannel.open(l.localAddress())) {
                    ch.write(ByteBuffer.wrap(hello));
                    assertTrue(ch.read(ByteBuffer.allocate(1 << 16)) > 0, "the Reply");
                    ch.shutdownOutput();
                    readToEnd(ch);
                }
                SessionTestSupport.await(loops, () -> l.stats().setupFailures() == 1);
                assertEquals(1, rejected.size(), "an end is no refusal");
            }
        }
    }

    /**
     * A record that fails authentication after the session is up ends the pipe's input: the session
     * does not wait for a carrier end that the abortive close never reports.
     */
    @Test void aForgedRecordEndsTheSessionAtOnce() throws Exception {
        try (EventLoops loops = EventLoops.create(1);
             var l = Zmux.listener(ListenerConfig.builder().session(sessions(loops).build())
                     .inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any());
             var relay = java.nio.channels.ServerSocketChannel.open().bind(new InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0))) {
            var toServer = new java.util.concurrent.CompletableFuture<SocketChannel>();
            Thread.ofPlatform().daemon().start(() -> {
                try (SocketChannel in = relay.accept(); SocketChannel out = SocketChannel.open(l.localAddress())) {
                    toServer.complete(out);
                    Thread back = Thread.ofPlatform().daemon().start(() -> copy(out, in));
                    copy(in, out);
                    back.join();
                } catch (Exception ended) { /* The test is over. */ }
            });
            PipeIo p = establish(tcp((InetSocketAddress) relay.getLocalAddress()), client().build());
            try (var c = Zmux.start(p, Role.CLIENT, sessions(loops).build()); var s = l.accept(WAIT)) {
                echo(c, s);
                // A whole record of the stream framing whose tag cannot verify, between two of the client's.
                ByteBuffer bad = ByteBuffer.allocate(2 + 32).putShort(0, (short) 32);
                SocketChannel target = toServer.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                while (bad.hasRemaining()) target.write(bad);
                assertNotNull(s.closed().get(5, TimeUnit.SECONDS));
            }
        }
    }

    private static void copy(SocketChannel from, SocketChannel to) {
        ByteBuffer b = ByteBuffer.allocate(1 << 16);
        try {
            while (from.read(b) >= 0) { b.flip(); while (b.hasRemaining()) to.write(b); b.clear(); }
        } catch (java.io.IOException ended) { /* Either side closed. */ }
    }
    /** A channel that cannot close one direction: its only close ends both. */
    private record WholeChannel(SocketChannel ch) implements java.nio.channels.ByteChannel {
        @Override public int read(ByteBuffer dst) throws java.io.IOException { return ch.read(dst); }
        @Override public int write(ByteBuffer src) throws java.io.IOException { return ch.write(src); }
        @Override public boolean isOpen() { return ch.isOpen(); }
        @Override public void close() throws java.io.IOException { ch.close(); }
    }

    /**
     * Over a carrier without a half-close, ending the sending direction keeps the carrier open: the client reads the
     * server's close, then finishes its own direction, and still sees the server's close code.
     */
    @Test @Timeout(120) void aCarrierWithoutHalfCloseKeepsTheCloseCode() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = sessions(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(ServerConfig.builder(gate(null)).staticKey(NODE).build())).build()).serve(NetworkTest.any())) {
                for (int round = 0; round < 200; round++) {
                    var whole = new WholeChannel(SocketChannel.open(l.localAddress())
                            .setOption(java.net.StandardSocketOptions.TCP_NODELAY, true));
                    try (var c = Zmux.start(establish(PipeChannel.pipe(whole, whole, Framing.BYTE_STREAM, 1 << 16), client().build()), Role.CLIENT, cfg);
                         var s = l.accept(WAIT)) {
                        ZmuxStream st = c.openBi(Preamble.EMPTY);
                        st.write("ping".getBytes(UTF_8));
                        ZmuxStream in = s.acceptBi();
                        assertArrayEquals("ping".getBytes(UTF_8), in.inputStream().readNBytes(4));
                        // Let the client acknowledge the handshake before the server hands off its close.
                        SessionTestSupport.afterRound(c);
                        c.driver.loop().advanceTimersForTests(ManualClock.ACK_DELAY_NANOS).get(10, TimeUnit.SECONDS);
                        s.close(7, "done");
                        try { st.inputStream().readAllBytes(); st.finish(); } catch (java.io.IOException expected) { /* The session ended. */ }
                        var why = assertInstanceOf(SessionError.ApplicationClosed.class, c.awaitClosed(WAIT), "round " + round);
                        assertEquals(7, why.code(), "round " + round);
                    }
                }
            }
        }
    }
}
