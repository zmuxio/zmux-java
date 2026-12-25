package io.zmux;

import io.zmux.control.CacheHostSupport;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeChannel;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.join.HelloPayload;
import io.zmux.internal.join.JoinPipe;
import io.zmux.internal.join.Joiner;
import io.zmux.internal.join.Kdf;
import io.zmux.internal.join.Mode;
import io.zmux.internal.join.Suite;
import io.zmux.internal.wire.TransportParams;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntUnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Attacks on Join over real listeners, sessions and TCP where the carrier matters. */
@Timeout(120)
class JoinAttackTest {
    private static final byte[] PSK = new byte[32];
    private static final Duration WAIT = Duration.ofSeconds(10);

    private static ZmuxConfig.Builder config(EventLoops loops) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build()).multipath(paths().steadyAttachments(4).build())
                .scheduling(Scheduling.builder().noProbation().build())
                .security(SecurityConfig.builder().allowRecordMode((c, m, p) -> true).build());
    }

    private static byte[] framed(int... frame) {
        byte[] out = new byte[frame.length + 1];
        out[0] = (byte) frame.length;
        for (int i = 0; i < frame.length; i++) out[i + 1] = (byte) frame[i];
        return out;
    }

    private static byte[] bytes(int... v) {
        byte[] b = new byte[v.length];
        for (int i = 0; i < v.length; i++) b[i] = (byte) v[i];
        return b;
    }

    private static void alive(ZmuxSession c, ZmuxSession s) throws Exception { SealTest.echo(c, s); }

    private static PipeOptions mode(RecordMode m) { return PipeOptions.builder().recordMode(m).build(); }

    /** A1 to A5: a third party reads one Hello and nothing else, whatever it answers; nothing of it reaches the session. */
    @Test void aThirdPartyReadsOneHelloAndNothingElse() throws Exception {
        byte[] fakeReply = new byte[1 + 32 + 2 + 16];
        fakeReply[0] = 3;
        fakeReply[34] = 16;
        Map<String, byte[]> answers = new LinkedHashMap<>();
        answers.put("A1 silent", null);
        answers.put("A2 forged acknowledgement", framed(0x80, 0, 0, 0x2a, 1, 2, 0, 0x80, 1, 0, 0, 0));
        answers.put("A3 forged stream data", framed(0x0f, 0, 0, 6, 'F', 'O', 'R', 'G', 'E', 'D'));
        answers.put("A4 forged CONNECTION_CLOSE", framed(0x1c, 0x0a, 0, 0));
        answers.put("A5 forged Reply", fakeReply);
        answers.put("A5 beyond max_record_size", bytes(0x80, 1, 0, 0, 0xff));
        answers.put("A5 beyond any record", bytes(0xc0, 0, 1, 0, 0, 0, 0, 0));
        answers.put("A5 garbage", bytes(2, 0xff, 0xff));
        for (RecordMode m : List.of(RecordMode.SEALED, RecordMode.BOUND, RecordMode.TRUSTED)) {
            for (var a : answers.entrySet()) oneAnswer(m, a.getKey(), a.getValue());
        }
    }

    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    private static void oneAnswer(RecordMode m, String name, byte[] answer) throws Exception {
        String what = m + " " + name;
        try (EventLoops loops = EventLoops.create(1); var party = ServerSocketChannel.open()) {
            party.bind(NetworkTest.any());
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(Duration.ofSeconds(30)).build()).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                SocketChannel near = SocketChannel.open(party.getLocalAddress());
                PipeIo io = PipeChannel.pipe(near, near, Framing.BYTE_STREAM, 1 << 16);
                if (m == RecordMode.BOUND) io = io.withCapabilities(caps -> caps.exporter((x, y, n) -> new byte[n]).carrierSecure(true));
                PipeIo carrier = io;
                Thread adder = Thread.ofVirtual().start(() -> {
                    try { c.addPipe(carrier, mode(m)); } catch (Exception expected) { /* It never joins. */ }
                });
                try (SocketChannel far = party.accept()) {
                    ByteBuffer hello = ByteBuffer.allocate(4096);
                    assertTrue(far.read(hello) > 0, what);
                    assertEquals(2, hello.get(0), what + ": a Hello first");
                    if (answer != null) far.write(ByteBuffer.wrap(answer));
                    Thread.sleep(30);
                    // Nothing more reached the carrier, and no pipe of it went ACTIVE.
                    far.configureBlocking(false);
                    int extra = far.read(ByteBuffer.allocate(16));
                    assertTrue(extra <= 0, what + ": bytes after the Hello");
                    for (var st : c.pipes()) {
                        if (st.id().value() != 0) {
                            var state = st.state();
                            if (state.isPresent()) assertNotEquals(PipeState.Outbound.ACTIVE, state.get().outbound(), what);
                        }
                    }
                    alive(c, s);
                }
                adder.join(5000);
                assertEquals(1, s.pipes().size(), what + ": a pipe at the server");
            }
        }
    }

    /** A TCP relay that copies, keeps what the client sent, and answers nothing of its own. */
    private static final class Relay implements AutoCloseable {
        final ServerSocketChannel server = ServerSocketChannel.open();
        final ByteArrayOutputStream fromClient = new ByteArrayOutputStream();
        final ByteArrayOutputStream fromServer = new ByteArrayOutputStream();

        Relay(InetSocketAddress target) throws Exception {
            server.bind(NetworkTest.any());
            Thread.ofPlatform().daemon().start(() -> {
                try (SocketChannel a = server.accept(); SocketChannel b = SocketChannel.open(target)) {
                    Thread t = Thread.ofPlatform().daemon().start(() -> copy(a, b, fromClient));
                    copy(b, a, fromServer);
                    t.join();
                } catch (Exception ignored) { /* The relay's end. */ }
            });
        }

        private static void copy(SocketChannel from, SocketChannel to, ByteArrayOutputStream keep) {
            ByteBuffer b = ByteBuffer.allocate(1 << 16);
            try {
                while (from.read(b.clear()) >= 0) {
                    b.flip();
                    keep.write(b.array(), 0, b.limit());
                    while (b.hasRemaining()) to.write(b);
                }
                to.shutdownOutput();
            } catch (Exception ended) {
                try { to.close(); } catch (Exception ignored) { /* Closing anyway. */ }
            }
        }

        InetSocketAddress address() throws Exception { return (InetSocketAddress) server.getLocalAddress(); }

        byte[] client() { return fromClient.toByteArray(); }
        byte[] backward() { return fromServer.toByteArray(); }
        @Override public void close() throws IOException { server.close(); }
    }

    private static boolean contains(byte[] hay, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= hay.length; i++) {
            for (int j = 0; j < needle.length; j++) if (hay[i + j] != needle[j]) continue outer;
            return true;
        }
        return false;
    }

    /**
     * Waits until the acceptor attached the joiner's pipe. The joiner's add returns once the Reply
     * verified, but the acceptor attaches only at Confirmed:
     * removing the first pipe before that leaves the acceptor without a live pipe (8.5).
     */
    static void attached(ZmuxSession acceptor, ZmuxPipe joined) throws Exception {
        joined.awaitAttached(java.time.Duration.ofSeconds(5));
        assertTrue(acceptor.pipes().stream().anyMatch(q -> q.id().value() == joined.id().value()), "the acceptor did not attach the pipe");
    }

    @Test void aSealedJoinPassesARelayThatSeesNoPlaintext() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT); var relay = new Relay(l.localAddress())) {
                ZmuxPipe p = c.addPipe(Zmux.dial(relay.address(), DialOptions.DEFAULT), mode(RecordMode.SEALED));
                attached(s, p);
                for (ZmuxPipe q : c.pipes()) if (q.id().value() == 0) q.abort();
                byte[] marker = "THE-PLAINTEXT-MARKER-0123456789".getBytes(UTF_8);
                ZmuxStream st = c.openBi(Preamble.EMPTY);
                st.write(marker);
                st.finish();
                ZmuxStream in = s.acceptBi();
                assertArrayEquals(marker, in.inputStream().readAllBytes());
                in.write(marker);
                in.finish();
                assertArrayEquals(marker, st.inputStream().readAllBytes());
                assertTrue(p.id().value() > 0);
                assertFalse(contains(relay.client(), marker), "plaintext towards the server");
                assertFalse(contains(relay.backward(), marker), "plaintext towards the client");
            }
        }
    }

    /**
     * Carries a Sealed join from the joiner to the acceptor unit by unit; {@code drop} drops whole
     * records, and {@code fin} ends the carrier at a record boundary.
     */
    private static final class UnitRelay implements AutoCloseable {
        final ServerSocketChannel server = ServerSocketChannel.open();
        final java.util.concurrent.atomic.AtomicBoolean drop = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.atomic.AtomicBoolean fin = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.atomic.AtomicLong dropped = new java.util.concurrent.atomic.AtomicLong();

        UnitRelay(InetSocketAddress target) throws Exception {
            server.bind(NetworkTest.any());
            Thread.ofVirtual().start(() -> {
                try (SocketChannel a = server.accept(); SocketChannel b = SocketChannel.open(target)) {
                    Thread back = Thread.ofVirtual().start(() -> {
                        ByteBuffer x = ByteBuffer.allocate(1 << 16);
                        try {
                            while (b.read(x.clear()) >= 0) {
                                x.flip();
                                while (x.hasRemaining()) a.write(x);
                            }
                        } catch (Exception ended) { /* The relay's end. */ }
                    });
                    forward(a, b);
                    back.join();
                } catch (Exception ignored) { /* The relay's end. */ }
            });
        }

        private void forward(SocketChannel from, SocketChannel to) throws Exception {
            from.configureBlocking(false);
            ByteBuffer buf = ByteBuffer.allocate(1 << 20);
            boolean units = false;
            while (true) {
                if (fin.get()) {
                    to.shutdownOutput();
                    from.configureBlocking(true);
                    while (from.read(buf.clear()) >= 0) { /* Drain the input after forwarding FIN. */ }
                    return;
                }
                int n = from.read(buf);
                if (n < 0) return;
                if (n == 0) Thread.sleep(1);
                buf.flip();
                if (!units && buf.remaining() >= 4 && buf.remaining() >= 4 + (buf.get(3) & 0xff) + 32) {
                    ByteBuffer head = buf.slice(0, 4 + (buf.get(3) & 0xff) + 32);
                    buf.position(head.remaining());
                    while (head.hasRemaining()) to.write(head);
                    units = true;
                }
                while (units && buf.remaining() >= 2) {
                    int unit = 2 + (buf.getShort(buf.position()) & 0xffff);
                    if (buf.remaining() < unit) break;
                    if (drop.get()) {
                        dropped.addAndGet(unit);
                    } else {
                        ByteBuffer one = buf.slice(buf.position(), unit);
                        while (one.hasRemaining()) to.write(one);
                    }
                    buf.position(buf.position() + unit);
                }
                buf.compact();
            }
        }

        InetSocketAddress address() throws Exception { return (InetSocketAddress) server.getLocalAddress(); }
        @Override public void close() throws IOException { server.close(); }
    }

    private interface Check { boolean ok() throws Exception; }

    private static void until(String what, Check c) throws Exception {
        long end = System.nanoTime() + 30_000_000_000L;
        while (!c.ok()) {
            assertTrue(System.nanoTime() < end, what);
            Thread.sleep(2);
        }
    }

    /** A carrier that ends at a record boundary with no PIPE_ABANDON fails its pipe: the data it lost is sent again and no stream sees an end. */
    @Test void aSealedEndAtARecordBoundaryIsAFailure() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT); var relay = new UnitRelay(l.localAddress())) {
                // The direct pipe is the backup tier, so the data goes over the relayed pipe whatever the schedulers measure.
                c.pipes().getFirst().update(PipeUpdate.builder().sendPriority(1).build());
                ZmuxPipe p = c.addPipe(Zmux.dial(relay.address(), DialOptions.DEFAULT), mode(RecordMode.SEALED));
                long id = p.id().value();
                until("the acceptor's pipe", () -> s.pipes().size() >= 2);
                ZmuxStream st = c.openBi(Preamble.EMPTY);
                st.write(new byte[] {7});
                ZmuxStream in = s.acceptBi();
                var read = new java.util.concurrent.CompletableFuture<Long>();
                Thread.ofVirtual().start(() -> {
                    try (var stream = in.inputStream()) {
                        byte[] buf = new byte[1 << 16];
                        long n = 0;
                        for (int k; (k = stream.read(buf)) >= 0; n += k) {
                            for (int i = 0; i < k; i++) if (buf[i] != 7) throw new AssertionError("a corrupt byte at " + (n + i));
                        }
                        read.complete(n);
                    } catch (Throwable e) {
                        read.completeExceptionally(e);
                    }
                });
                relay.drop.set(true);
                byte[] chunk = new byte[4096];
                Arrays.fill(chunk, (byte) 7);
                long total = 1, end = System.nanoTime() + 30_000_000_000L;
                while (relay.dropped.get() < 2048) {
                    assertTrue(System.nanoTime() < end, "nothing went over the relayed pipe");
                    st.write(chunk);
                    total += chunk.length;
                }
                relay.fin.set(true);
                until("the end to fail the pipe", () -> {
                    for (ZmuxPipe q : s.pipes()) {
                        if (q.id().value() == id) {
                            var state = q.state();
                            return state.isEmpty() || state.get().outbound() == PipeState.Outbound.FAILED;
                        }
                    }
                    return true;
                });
                until("the lost data to be sent again", () -> c.stats().bytesReinjected() > 0);
                assertFalse(read.isDone(), "the stream saw an end");
                st.write(chunk);
                total += chunk.length;
                st.finish();
                assertEquals(total, read.get(30, java.util.concurrent.TimeUnit.SECONDS));
                alive(c, s);
            }
        }
    }

    /** A Hello in Bound on a carrier with no Binding is refused as binding_unavailable and counted, whatever the joiner mixed. */
    @Test void aBoundHelloWithoutABindingIsBindingUnavailable() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).build();
            var reasons = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var lc = ListenerConfig.builder().session(cfg).onReject(i -> reasons.add(i.reason())).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any()); var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT);
                 SocketChannel near = SocketChannel.open(l.localAddress())) {
                long auth = s.stats().joinAuthFailures();
                near.write(ByteBuffer.wrap(helloFor(c, 40, Mode.BOUND, new byte[32], null)));
                LeadingParameters.skip(near);
                assertEquals(-1, near.read(ByteBuffer.allocate(64)), "nothing is answered");
                until("the refusal", () -> reasons.equals(List.of("binding_unavailable")));
                until("the count", () -> s.stats().joinAuthFailures() == auth + 1);
                alive(c, s);
            }
        }
    }

    /** A Bound join through a party that terminates the carrier: the two ends export different values. */
    @Test void aBoundJoinThroughARelayFailsAtTheAcceptor() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(Duration.ofSeconds(30)).build()).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                long before = l.stats().rejected();
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(pair[1].withCapabilities(caps -> caps.exporter((x, y, n) -> new byte[n]).carrierSecure(true)), JoinHint.inBand(new InetSocketAddress("127.0.0.1", 1)));
                PipeIo near = pair[0].withCapabilities(caps -> caps.exporter((x, y, n) -> { byte[] o = new byte[n]; Arrays.fill(o, (byte) 1); return o; }).carrierSecure(true));
                assertThrows(Exception.class, () -> c.addPipe(near, mode(RecordMode.BOUND)));
                until("the rejection", () -> l.stats().rejected() > before);
                until("the acceptor's count", () -> s.stats().joinAuthFailures() > 0);
                alive(c, s);
            }
        }
    }

    /** A real TCP join, its Hello replayed on a new TCP carrier: counted by the session, refused by the listener. */
    @Test void aReplayIsCountedByTheSessionAndRefusedByTheListener() throws Exception {
        for (RecordMode m : List.of(RecordMode.SEALED, RecordMode.TRUSTED)) {
            try (EventLoops loops = EventLoops.create(2)) {
                ZmuxConfig cfg = config(loops).build();
                try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                     var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT); var relay = new Relay(l.localAddress())) {
                    ZmuxPipe p = c.addPipe(Zmux.dial(relay.address(), DialOptions.DEFAULT), mode(m));
                    for (long end = System.nanoTime() + 5_000_000_000L; s.pipes().size() < 2 && System.nanoTime() < end; ) Thread.sleep(5);
                    assertEquals(2, s.pipes().size());
                    byte[] sent = relay.client();
                    var hello = io.zmux.internal.join.Hello.parse(sent, 0, sent.length, io.zmux.internal.join.Framing.STREAM);
                    int helloLen = hello.consumed();
                    long replays = s.stats().joinReplays(), rejected = l.stats().rejected(), added = s.stats().pipesAdded();
                    try (SocketChannel again = SocketChannel.open(l.localAddress())) {
                        again.write(ByteBuffer.wrap(sent, 0, helloLen));
                        ByteBuffer b = ByteBuffer.allocate(4096);
                        try {
                            while (b.hasRemaining() && again.read(b) >= 0) { /* read to the end */ }
                        } catch (java.io.IOException reset) { /* An abortive end is an end. */ }
                        assertEquals(0, LeadingParameters.after(b.array(), b.position()), m + ": a replay gets nothing but the parameters");
                    }
                    for (long end = System.nanoTime() + 5_000_000_000L; s.stats().joinReplays() == replays && System.nanoTime() < end; ) Thread.sleep(5);
                    assertEquals(replays + 1, s.stats().joinReplays(), m + ": counted by the session");
                    assertTrue(l.stats().rejected() > rejected, m + ": refused by the listener");
                    assertEquals(added, s.stats().pipesAdded(), m.name());
                    assertEquals(2, s.pipes().size(), m.name());
                    assertTrue(p.id().value() > 0);
                    alive(c, s);
                }
            }
        }
    }

    /** A Bound Hello replayed on another path: its Binding differs, so it does not open there. */
    @Test void aBoundHelloDoesNotVerifyOnAnotherCarrier() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                byte[] hello = helloFor(c, 40, Mode.BOUND, new byte[32], null);
                long auth = s.stats().joinAuthFailures(), replays = s.stats().joinReplays();
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(pair[1].withCapabilities(caps -> caps.exporter((x, y, n) -> { byte[] o = new byte[n]; Arrays.fill(o, (byte) 2); return o; }).carrierSecure(true)),
                        JoinHint.inBand(new InetSocketAddress("127.0.0.1", 1)));
                PipeChannel near = PipeChannel.of(pair[0]);
                near.write(ByteBuffer.wrap(hello));
                LeadingParameters.skip(near);
                assertEquals(-1, near.read(ByteBuffer.allocate(64)), "nothing is answered");
                until("the count", () -> s.stats().joinAuthFailures() == auth + 1);
                assertEquals(replays, s.stats().joinReplays());
                assertEquals(1, s.pipes().size());
                alive(c, s);
            }
        }
    }

    @SuppressWarnings("try") // Stop the listener while the authorized reply is held.
    @Test void stopBeforeARefusalReplyWritesNothingAndPublishesNoPipe() throws Exception {
        // HS-04.
        var arm = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CompletableFuture<Void>();
        try (var loops = EventLoops.create(2)) {
            var cfg = config(loops).multipath(paths().steadyAttachments(2).build()).shaping(ShapingConfig.builder().handshakeShaper(view -> {
                if (arm.get() && view.message().equals("reply")) { entered.countDown(); release.join(); }
                return null;
            }).build()).build();
            try (var l = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config(loops).build()); var s = l.accept(WAIT);
                 var near = SocketChannel.open(l.localAddress())) {
                c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                assertEquals(2, s.pipes().size());
                arm.set(true);
                near.write(ByteBuffer.wrap(helloFor(c, 20, Mode.SEALED, new byte[0], null)));
                try {
                    assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
                    l.close();
                } finally { release.complete(null); }
                LeadingParameters.skip(near);
                assertEquals(-1, near.read(ByteBuffer.allocate(256)));
                var marker = new SessionEvent.CapacityRestored(23);
                s.driver.executeCarrier(() -> s.driver.addApplicationEvent(marker, marker));
                SessionEvent event;
                while ((event = s.nextEvent(WAIT)) != marker) {
                    if (event instanceof SessionEvent.PipeAdded added) assertNotEquals(20, added.pipe().value());
                    if (event instanceof SessionEvent.PipeJoined joined) assertNotEquals(20, joined.pipe().value());
                }
            }
        } finally { release.complete(null); }
    }

    /** Closing the session or the listener ends an Unconfirmed carrier at once, and rejects nobody. */
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void closingEndsAnUnconfirmedCarrier() throws Exception {
        // HS-24.
        for (String what : List.of("session", "listener")) {
            try (EventLoops loops = EventLoops.create(2)) {
                java.util.concurrent.atomic.AtomicInteger rejects = new java.util.concurrent.atomic.AtomicInteger();
                ZmuxConfig cfg = config(loops).build();
                var lc = ListenerConfig.builder().session(cfg).onReject(i -> rejects.incrementAndGet()).build();
                try (var l = Zmux.listener(lc).serve(NetworkTest.any());
                     var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT);
                     SocketChannel near = SocketChannel.open(l.localAddress())) {
                    near.write(ByteBuffer.wrap(helloFor(c, 20, Mode.SEALED, new byte[0], null)));
                    LeadingParameters.skip(near);
                    var in = near.socket().getInputStream();
                    int lengthOffset = 1 + Suite.AES.nonceLen();
                    byte[] header = in.readNBytes(lengthOffset + Short.BYTES);
                    assertEquals(lengthOffset + Short.BYTES, header.length, "the Reply header");
                    assertEquals(io.zmux.internal.join.Frames.REPLY_TYPE, header[0]);
                    int length = Short.toUnsignedInt(ByteBuffer.wrap(header).getShort(lengthOffset));
                    assertEquals(length, in.readNBytes(length).length, "the Reply ciphertext");
                    long rejected = l.stats().rejected();
                    if (what.equals("session")) s.close(); else l.close();
                    assertEquals(-1, near.read(ByteBuffer.allocate(64)), what);
                    SessionTestSupport.await(loops, () -> l.stats().refused() > 0);
                    assertEquals(rejected, l.stats().rejected(), what + ": not a rejection");
                    assertEquals(0, rejects.get(), what);
                }
            }
        }
    }

    private static final class ReplyGate implements io.zmux.carrier.HandshakeShaper, AutoCloseable {
        final java.util.concurrent.CompletableFuture<Void> entered = new java.util.concurrent.CompletableFuture<>();
        final java.util.concurrent.CompletableFuture<Void> release = new java.util.concurrent.CompletableFuture<>();

        @Override public UnitPlan plan(View view) {
            if (view.handshake().equals("join") && view.message().equals("reply")) {
                entered.complete(null);
                release.join();
            }
            return UnitPlan.NONE;
        }

        @Override public void close() { release.complete(null); }
    }

    /** Closing a session while its Join Reply plan is in flight is no authentication failure. */
    @SuppressWarnings("try") // Close is itself the input to the test.
    @Test void aSessionEndDuringAReplyPlanRejectsNobody() throws Exception {
        try (var loops = EventLoops.create(2); var gate = new ReplyGate()) {
            var cfg = config(loops).shaping(ShapingConfig.builder().handshakeShaper(gate).build()).build();
            var lc = ListenerConfig.of(cfg);
            try (var l = Zmux.listener(lc).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config(loops).build()); var s = l.accept(WAIT);
                 var near = SocketChannel.open(l.localAddress())) {
                near.write(ByteBuffer.wrap(helloFor(c, 20, Mode.SEALED, new byte[0], null)));
                try {
                    gate.entered.get(30, java.util.concurrent.TimeUnit.SECONDS);
                    long rejected = l.stats().rejected();
                    long refused = l.stats().refused();
                    s.close();
                    LeadingParameters.skip(near);
                    assertEquals(-1, near.read(ByteBuffer.allocate(64)));
                    SessionTestSupport.await(loops, () -> l.stats().refused() > refused);
                    assertEquals(rejected, l.stats().rejected());
                } finally { gate.close(); }
            }
        }
    }

    /** The acceptor's deadline starts at the slot, even if the Reply's handoff consumes part of it. */
    @SuppressWarnings("try") // Releasing the script gate early is one of the two test cases.
    @Test void theAcceptorsDeadlineRunsFromItsSlot() throws Exception {
        var timeout = Duration.ofSeconds(1);
        for (boolean reply : new boolean[] {true, false}) {
            try (var loops = EventLoops.create(2); var gate = new ReplyGate()) {
                var clock = new ManualClock();
                var cfg = config(loops)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                        .timeouts(Timeouts.builder().joinTimeout(timeout).build())
                        .shaping(ShapingConfig.builder().handshakeShaper(gate).build()).build();
                try (var l = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                     var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config(loops).build()); var s = l.accept(WAIT);
                     var near = SocketChannel.open(l.localAddress())) {
                    long timedOut = l.stats().timedOut();
                    near.write(ByteBuffer.wrap(helloFor(c, 20, Mode.SEALED, new byte[0], null)));
                    LeadingParameters.skip(near);
                    try {
                        gate.entered.get(30, java.util.concurrent.TimeUnit.SECONDS);
                        if (reply) {
                            clock.advance(timeout.dividedBy(2));
                            gate.close();
                            assertTrue(near.read(ByteBuffer.allocate(4096)) > 0, "the Reply was handed off");
                        }
                        clock.advance(timeout.minusNanos(clock.now()).minusNanos(1));
                        SessionTestSupport.awaitOwners(s);
                        assertEquals(timedOut, l.stats().timedOut(), "before the slot deadline");
                        clock.advance(Duration.ofNanos(1));
                        assertEquals(-1, near.read(ByteBuffer.allocate(4096)), "the slot expired at equality");
                        SessionTestSupport.await(loops, () -> l.stats().timedOut() == timedOut + 1);
                    } finally { gate.close(); }
                }
            }
        }
    }

    /** A writer whose nth write and close wait for a gate; counts its closing. */
    private static final class GatedWriter implements PipeWriter {
        final PipeWriter inner;
        final int nth;
        final java.util.concurrent.atomic.AtomicInteger writes = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.CountDownLatch gate = new java.util.concurrent.CountDownLatch(1), blocked = new java.util.concurrent.CountDownLatch(1);
        final java.util.concurrent.CountDownLatch closed = new java.util.concurrent.CountDownLatch(1);
        final boolean closeWaits;

        GatedWriter(PipeWriter inner, int nth, boolean closeWaits) { this.inner = inner; this.nth = nth; this.closeWaits = closeWaits; }

        @Override public void write(OutboundBatch data, Completion done) {
            if (writes.incrementAndGet() != nth) { inner.write(data, done); return; }
            blocked.countDown();
            Thread.ofVirtual().start(() -> {
                try { gate.await(); } catch (InterruptedException e) { return; }
                inner.write(data, done);
            });
        }

        private void closing(Runnable then) {
            if (closeWaits) {
                blocked.countDown();
                try { gate.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
            closed.countDown();
            then.run();
        }

        @Override public void close() { closing(inner::close); }
        @Override public void abort(Throwable cause) { closing(() -> inner.abort(cause)); }
    }

    /** The end of the session or of the attachment while the Confirm is written starts nothing and closes the carrier. */
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void anEndWhileTheConfirmIsWrittenStartsNoPipe() throws Exception {
        for (String what : List.of("close", "abort")) {
            try (EventLoops loops = EventLoops.create(2)) {
                ZmuxConfig cfg = config(loops).build();
                try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                     var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var unused = l.accept(WAIT)) {
                    PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    l.adapter().handle(pair[1], JoinHint.inBand(new InetSocketAddress("127.0.0.1", 1)));
                    GatedWriter w = new GatedWriter(pair[0].writer(), 2, false); // the Hello, then the Confirm
                    PipeIo carrier = PipeIo.of(pair[0].reader(), w).withLabel("gated");
                    var added = new java.util.concurrent.CompletableFuture<ZmuxPipe>();
                    Thread.ofVirtual().start(() -> {
                        try { added.complete(c.addPipe(carrier, PipeOptions.defaults())); } catch (Throwable e) { added.completeExceptionally(e); }
                    });
                    assertTrue(w.blocked.await(5, java.util.concurrent.TimeUnit.SECONDS));
                    if (what.equals("close")) {
                        c.close();
                    } else {
                        for (ZmuxPipe q : c.pipes()) if (q.id().value() != 0) q.abort();
                    }
                    w.gate.countDown();
                    assertThrows(java.util.concurrent.ExecutionException.class, () -> added.get(5, java.util.concurrent.TimeUnit.SECONDS), what);
                    assertTrue(w.closed.await(5, java.util.concurrent.TimeUnit.SECONDS), what + ": carrier closed");
                    if (what.equals("close")) c.closed().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
                }
            }
        }
    }

    /** A carrier half that takes its time to close holds up nothing on the loop. */
    @Test void aSlowCarrierCloseDoesNotHoldTheLoop() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(pair[1], JoinHint.inBand(new InetSocketAddress("127.0.0.1", 1)));
                GatedWriter w = new GatedWriter(pair[0].writer(), -1, true);
                try {
                    ZmuxPipe p = c.addPipe(PipeIo.of(pair[0].reader(), w).withLabel("gated"), PipeOptions.defaults());
                    assertEquals(1, w.gate.getCount());
                    p.abort();
                    assertTrue(w.blocked.await(5, java.util.concurrent.TimeUnit.SECONDS));
                    var other = new java.util.concurrent.CompletableFuture<Void>();
                    Thread.ofVirtual().start(() -> {
                        try { alive(c, s); other.complete(null); } catch (Throwable e) { other.completeExceptionally(e); }
                    });
                    other.get(5, java.util.concurrent.TimeUnit.SECONDS);
                } finally {
                    w.gate.countDown();
                }
            }
        }
    }

    /** Bound on a split carrier goes no further than the local check; a Hello of that Mode fails as any wrong Binding. */
    @Test void aSplitCarrierCannotUseBound() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                PipeIo[] a = MemoryPipe.pair(Framing.BYTE_STREAM), b = MemoryPipe.pair(Framing.BYTE_STREAM);
                var writes = new java.util.concurrent.atomic.AtomicInteger();
                PipeWriter counted = new PipeWriter() {
                    @Override public void write(OutboundBatch d, Completion done) { writes.incrementAndGet(); a[0].writer().write(d, done); }
                    @Override public void close() { a[0].writer().close(); }
                };
                PipeIo up = PipeIo.of(PipeIo.NO_READER, counted).withLabel("up").withCapabilities(caps -> caps.exporter((x, y, n) -> new byte[n]).carrierSecure(true));
                PipeIo down = PipeIo.of(b[0].reader(), PipeIo.NO_WRITER).withLabel("down").withCapabilities(caps -> caps.exporter((x, y, n) -> new byte[n]).carrierSecure(true));
                PipeIo split = PipeIo.split(up, down);
                assertTrue(split.isCarrierSecure());
                assertThrows(Exception.class, () -> c.addPipe(split, mode(RecordMode.BOUND)));
                assertEquals(0, writes.get(), "no byte is sent");
                alive(c, s);
            }
        }
    }

    @Test void aPairKeepsWhatDescribesItsHalves() {
        PipeIo[] a = MemoryPipe.pair(Framing.BYTE_STREAM);
        PipeIo up = PipeIo.of(PipeIo.NO_READER, a[0].writer()).withLabel("up").withCapabilities(caps -> caps.writeOverhead(5).fateGroup(3)).withVariant("v");
        PipeIo down = PipeIo.of(a[0].reader(), PipeIo.NO_WRITER).withLabel("down").withCapabilities(caps -> caps.writeOverhead(9).fateGroup(4)).withVariant("w");
        PipeIo p = PipeIo.split(up, down);
        assertEquals(5, p.capabilities().writeOverhead(), "this end writes on the uplink");
        assertEquals(3, p.capabilities().fateGroup());
        assertEquals("v", p.variant());
        assertEquals(CarrierKind.SPLIT, p.carrier());
        // The acceptor: reads the uplink, writes the downlink.
        PipeIo up2 = PipeIo.of(a[1].reader(), PipeIo.NO_WRITER).withLabel("up").withCapabilities(caps -> caps.writeOverhead(5).fateGroup(3)).withVariant("v");
        PipeIo down2 = PipeIo.of(PipeIo.NO_READER, a[1].writer()).withLabel("down").withCapabilities(caps -> caps.writeOverhead(9).fateGroup(4)).withVariant("w");
        PipeIo q = PipeIo.split(up2, down2);
        assertEquals(9, q.capabilities().writeOverhead(), "this end writes on the downlink");
        assertEquals(3, q.capabilities().fateGroup());
        assertEquals("v", q.variant());
    }

    @Test void aEmptyPlanIsAPlanAndNoneIsCounted() throws Exception {
        for (boolean planned : List.of(true, false)) {
            try (EventLoops loops = EventLoops.create(1)) {
                ZmuxConfig cfg = config(loops)
                        .shaping(ShapingConfig.builder().handshakeShaper(v -> planned ? io.zmux.carrier.HandshakeShaper.UnitPlan.NONE : null).build()).build();
                try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                     var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var unused = l.accept(WAIT)) {
                    c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    SessionTestSupport.await(c, () -> c.stats().pipesAdded() >= 2);
                    var stats = c.driver.shapingStats();
                    long n = stats == null ? 0 : stats.handshakeUnplanned();
                    if (planned) assertEquals(0, n);
                    else assertTrue(n >= 2, "unplanned " + n);
                }
            }
        }
    }

    /** A first batch asked for beyond what a Hello's ciphertext holds does not fail the join. */
    @Test void aFirstBatchBeyondTheHellosCiphertextStillJoins() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().joinEarlyHello(70_000).steadyAttachments(2).resumeTimeout(Duration.ofSeconds(30))
                            .pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build())
                    .scheduling(Scheduling.builder().noProbation().build()).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                ZmuxStream st = c.openBi(Preamble.EMPTY);
                for (ZmuxPipe q : c.pipes()) q.abort();
                SessionTestSupport.awaitEvent(SessionEvent.SessionSuspended.class, () -> c.nextEvent(WAIT));
                st.write(new byte[64 << 10]);
                assertTrue(c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults()).id().value() > 0);
                st.write(new byte[64 << 10]);
                assertEquals(128 << 10, s.acceptBi().inputStream().readNBytes(128 << 10).length);
            }
        }
    }

    @Test void anAuthenticatedHelloPrepaysItsEarlyBatchUntilRejected() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = config(loops).build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = listener.accept(WAIT)) {
                var wire = helloFor(c, 20, Mode.SEALED, new byte[0], new byte[2048]);
                var framing = io.zmux.internal.join.Framing.STREAM;
                var hello = io.zmux.internal.join.Hello.parseExact(wire, 0, wire.length, framing);
                var budget = s.core.sharedBudget().ledger();
                long charge = 8192L + hello.ciphertext().length + 2048;
                s.run(op -> {
                    long initial = budget.used();
                    budget.limit(initial + charge - 1);
                    var denied = s.core.openHello(hello, framing, new byte[0]);
                    assertEquals(io.zmux.internal.core.Joins.JoinResult.CLOSE, denied.result());
                    assertEquals("memory_budget", denied.reason());
                    assertEquals("memory_pressure", denied.rejectionReason());
                    assertNull(denied.join());

                    budget.limit(initial + charge);
                    var owned = s.core.openHello(hello, framing, new byte[0]);
                    assertEquals(io.zmux.internal.core.Joins.JoinResult.ACCEPTED, owned.result());
                    try (var peer = owned.join()) {
                        assertEquals(2048, peer.firstBatchBytes());
                        assertEquals(initial + charge, budget.used());
                        budget.limit(initial);
                        assertEquals(initial + charge, budget.used(), "a lower limit takes nothing back");
                    }
                    assertEquals(initial, budget.used());
                    return null;
                });
            }
        }
    }

    /** A joiner stopped after the Hello: keys as the session's own, with an optional batch. */
    private static byte[] helloFor(ZmuxSession c, long id, Mode m, byte[] binding, byte[] batch) throws Exception {
        var local = (TransportParams) c.run(op -> c.core.localParams());
        var peer = (TransportParams) c.run(op -> c.core.peerParams());
        byte[] secret = Kdf.sessionSecret(local.sessionNonce, peer.sessionNonce, new byte[0], PSK);
        byte[] suites = io.zmux.internal.join.SessionCrypto.session(local.sessionCrypto, peer.sessionCrypto);
        byte[] psk = Kdf.joinPsk(Suite.AES, secret, true, suites);
        var j = Joiner.create(Suite.AES, m, io.zmux.internal.join.Framing.STREAM, peer.locator, psk, binding);
        return j.writeHello(new HelloPayload(new JoinPipe(id, 2, 0, 0, 0), batch, 0));
    }

    /** Unconfirmed attachments hold no capacity: full of them, a real join still fits, and none ends a suspension. */
    @Test void unconfirmedCarriersDoNotCrowdOutAJoinOrEndASuspension() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .security(SecurityConfig.builder().allowRecordMode((c, m, p) -> true).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2).resumeTimeout(Duration.ofSeconds(30))
                            .pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build())
                    .scheduling(Scheduling.builder().noProbation().build()).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                SocketChannel[] held = new SocketChannel[4];
                try {
                    for (int i = 0; i < held.length; i++) {
                        held[i] = SocketChannel.open(l.localAddress());
                        held[i].write(ByteBuffer.wrap(helloFor(c, 20 + 2L * i, Mode.SEALED, new byte[0], null)));
                        assertTrue(held[i].read(ByteBuffer.allocate(4096)) > 0, "an authenticated Hello gets its Reply");
                    }
                    assertEquals(1, s.pipes().size(), "no pipe before Confirmed");
                    ZmuxPipe real = c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    assertTrue(real.id().value() > 0);
                    for (long end = System.nanoTime() + 5_000_000_000L; s.pipes().size() < 2 && System.nanoTime() < end; ) Thread.sleep(5);
                    assertEquals(2, s.pipes().size());
                    alive(c, s);
                    // All real pipes gone: the session suspends, and an Unconfirmed carrier does not end that.
                    for (ZmuxPipe q : c.pipes()) q.abort();
                    for (long end = System.nanoTime() + 5_000_000_000L; s.stats().suspensions() == 0 && System.nanoTime() < end; ) Thread.sleep(5);
                    assertTrue(s.stats().suspensions() > 0, "suspended");
                    long added = s.stats().pipesAdded();
                    try (SocketChannel another = SocketChannel.open(l.localAddress())) {
                        another.write(ByteBuffer.wrap(helloFor(c, 30, Mode.SEALED, new byte[0], null)));
                        assertTrue(another.read(ByteBuffer.allocate(4096)) > 0);
                        assertEquals(added, s.stats().pipesAdded(), "no pipe");
                        assertEquals(0, activePipes(s), "still suspended");
                    }
                } finally {
                    for (SocketChannel ch : held) if (ch != null) ch.close();
                }
            }
        }
    }

    private static long activePipes(ZmuxSession s) throws Exception {
        long n = 0;
        for (ZmuxPipe q : s.pipes()) if (q.state().map(x -> x.outbound() == PipeState.Outbound.ACTIVE).orElse(false)) n++;
        return n;
    }

    @Test void aFirstBatchFrameInErrorIsDroppedAndCounted() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                long id = 20;
                for (byte[] batch : List.of(bytes(0xff), bytes(0x10, 0x80, 0, 0, 0))) {
                    long before = s.stats().joinBatchDropped();
                    try (SocketChannel ch = SocketChannel.open(l.localAddress())) {
                        ch.write(ByteBuffer.wrap(helloFor(c, id, Mode.SEALED, new byte[0], batch)));
                        assertTrue(ch.read(ByteBuffer.allocate(4096)) > 0, "a Reply: the batch failed alone");
                    }
                    id += 2;
                    until("the batch's count", () -> s.stats().joinBatchDropped() > before);
                    alive(c, s);
                }
            }
        }
    }

    /** First-write tampering with the secret flags of a session's parameters on the path. */
    private static PipeIo tampered(PipeIo p, IntUnaryOperator flags) {
        PipeWriter w = p.writer();
        return p.withHalves(p.reader(), new PipeWriter() {
            private boolean done;
            @Override public void write(OutboundBatch batch, Completion c) {
                if (done) { w.write(batch, c); return; }
                done = true;
                byte[] out = new byte[batch.bytes()];
                ByteBuffer to = ByteBuffer.wrap(out);
                for (int i = 0; i < batch.segmentCount(); i++) to.put(batch.segment(i).duplicate());
                ByteBuffer id = ByteBuffer.allocate(8);
                io.zmux.internal.wire.VarInt.put(id, TransportParams.ID_MULTIPATH);
                byte[] idBytes = Arrays.copyOf(id.array(), id.position());
                outer:
                for (int i = 0; i + idBytes.length < out.length; i++) {
                    for (int j = 0; j < idBytes.length; j++) if (out[i + j] != idBytes[j]) continue outer;
                    int at = i + idBytes.length;
                    at += io.zmux.internal.wire.VarInt.lengthOf(out[at]); // The value's length.
                    out[at] = (byte) flags.applyAsInt(out[at] & 0xff);
                    break;
                }
                w.write(OutboundBatch.of(ByteBuffer.wrap(out)), c);
            }
            @Override public void close() { w.close(); }
            @Override public void abort(Throwable cause) { w.abort(cause); }
        });
    }

    @Test void aClearedSecretFlagClosesTheSessionAndNeverTakesTheIntersection() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            PipeAuth both = PipeAuth.builder().psk(PSK).exporter(true).endToEnd(true).build();
            ZmuxConfig cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(both).build()).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(Duration.ofSeconds(30)).build()).build()).serve(NetworkTest.any())) {
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                PipeIo.Exporter same = (x, y, n) -> new byte[n];
                l.adapter().handle(pair[1].withCapabilities(caps -> caps.exporter(same)), JoinHint.inBand(new InetSocketAddress("127.0.0.1", 1)));
                PipeIo near = tampered(pair[0].withCapabilities(caps -> caps.exporter(same)), f -> f & ~TransportParams.SECRET_PSK);
                ZmuxSession c = null;
                try {
                    c = Zmux.start(near, Role.CLIENT, cfg);
                    for (long end = System.nanoTime() + 5_000_000_000L; !c.isClosed() && System.nanoTime() < end; ) Thread.sleep(5);
                    assertTrue(c.isClosed(), "the client's end closes");
                } catch (java.io.IOException refused) {
                    // Closed before it was established: as good.
                } finally {
                    if (c != null) c.close();
                }
                try {
                    ZmuxSession s = l.accept(Duration.ofMillis(200));
                    if (s == null) return; // None accepted: as good.
                    for (long end = System.nanoTime() + 5_000_000_000L; !s.isClosed() && System.nanoTime() < end; ) Thread.sleep(5);
                    assertTrue(s.isClosed(), "a session with differing flags does not live");
                } catch (java.io.IOException none) { /* None accepted: as good. */ }
            }
        }
    }

    @Test void clearingEveryFlagLeavesNoJoinKeys() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(Duration.ofSeconds(30)).build()).build()).serve(NetworkTest.any())) {
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(pair[1], JoinHint.inBand(new InetSocketAddress("127.0.0.1", 1)));
                ZmuxSession c = Zmux.start(tampered(pair[0], f -> 0), Role.CLIENT, cfg);
                try {
                    ZmuxSession s = l.accept(WAIT);
                    assertFalse(s.info().multipath() && s.joinReady(), "no join keys");
                    assertThrows(Exception.class, () -> s.addPipe(MemoryPipe.pair(Framing.BYTE_STREAM)[0], PipeOptions.defaults()));
                    assertThrows(Exception.class, () -> c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults()));
                } catch (java.io.IOException closedInstead) {
                    assertNotNull(closedInstead); // A session that closes never joins either.
                } finally {
                    c.close();
                }
            }
        }
    }

    /** With an unmanaged first pipe the mode stays Unmanaged for the session's life, its first pipe gone or not. */
    @Test void weakestRecordModeOfAnUnmanagedFirstPipeLastsTheSession() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                assertEquals(RecordMode.UNMANAGED, c.info().weakestRecordMode());
                ZmuxPipe p = c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                assertEquals(RecordMode.SEALED, p.stats().orElseThrow().recordMode());
                attached(s, p);
                for (ZmuxPipe q : c.pipes()) if (q.id().value() == 0) q.abort();
                alive(c, s);
                assertEquals(RecordMode.UNMANAGED, c.info().weakestRecordMode());
                assertEquals(RecordMode.UNMANAGED, s.info().weakestRecordMode());
            }
        }
    }

    /** On the secure carrier it is the weakest live pipe's. */
    @Test void weakestRecordModeOnTheSecureCarrierFollowsItsPipes() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = SealTest.sessions(loops).security(SecurityConfig.builder().allowRecordMode((c, m, p) -> true).build()).build();
            var lc = ListenerConfig.builder().session(cfg).inboundTransform(io.zmux.seal.Seal.server(io.zmux.seal.ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE).build())).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any());
                 var c = Zmux.start(SealTest.establish(SealTest.tcp(l.localAddress()), SealTest.client().build()), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                alive(c, s);
                assertEquals(RecordMode.SEALED, c.info().weakestRecordMode());
                ZmuxPipe t = c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), mode(RecordMode.TRUSTED));
                assertEquals(RecordMode.TRUSTED, c.info().weakestRecordMode());
                for (long end = System.nanoTime() + 5_000_000_000L; s.info().weakestRecordMode() != RecordMode.TRUSTED && System.nanoTime() < end; ) Thread.sleep(5);
                assertEquals(RecordMode.TRUSTED, s.info().weakestRecordMode());
                t.abort();
                for (long end = System.nanoTime() + 5_000_000_000L; c.info().weakestRecordMode() != RecordMode.SEALED && System.nanoTime() < end; ) Thread.sleep(5);
                assertEquals(RecordMode.SEALED, c.info().weakestRecordMode());
            }
        }
    }

    /** Waits for the carrier's end, asserting that nothing is read before. */
    private static void silentEnd(SocketChannel ch) {
        var got = new java.io.ByteArrayOutputStream();
        try {
            ByteBuffer b = ByteBuffer.allocate(4096);
            for (int n; (n = ch.read(b)) >= 0; b.clear()) got.write(b.array(), 0, n);
        } catch (java.io.IOException reset) { /* An abortive end is an end. */ }
        byte[] all = got.toByteArray();
        assertEquals(0, LeadingParameters.after(all, all.length), "a refused Join gets nothing but the listener's parameters");
    }

    /** A carrier refused already (reported in reasons) stays open until due has passed on clock. */
    private static void stalls(EventLoops loops, ManualClock clock, SocketChannel ch, List<String> reasons, String reason, Duration due) throws Exception {
        until("the refusal", () -> !reasons.isEmpty());
        assertEquals(List.of(reason), reasons);
        var ended = new java.util.concurrent.FutureTask<Void>(() -> silentEnd(ch), null);
        Thread.ofVirtual().start(ended);
        clock.advance(due.minusNanos(1));
        for (int i = 0; i < 2; i++) loops.next().advanceTimersForTests(0).get(); // a turn of each loop
        assertFalse(ended.isDone(), "stalled until the deadline");
        clock.advance(Duration.ofNanos(1));
        ended.get(10, java.util.concurrent.TimeUnit.SECONDS);
    }

    /** A Hello for a known Locator that fails authentication. */
    private static byte[] forged(ZmuxSession c, long id) throws Exception {
        byte[] h = helloFor(c, id, Mode.SEALED, new byte[0], null);
        h[h.length - 1] ^= 1;
        return h;
    }

    /** A stalled Join ends at its deadline: the named session's join timeout, the listener's pending one without a session. */
    @Test void aStalledJoinLastsUntilItsDeadline() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            for (boolean known : List.of(true, false)) {
                Duration due = Duration.ofMillis(800), other = Duration.ofSeconds(20);
                var clock = new ManualClock();
                var domain = clock.domain();
                ZmuxConfig listener = config(loops)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .timeouts(Timeouts.builder().joinTimeout(Duration.ofSeconds(15)).build()).build();
                ZmuxConfig own = config(loops)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .timeouts(Timeouts.builder().joinTimeout(known ? due : other).build()).build();
                List<String> reasons = new java.util.concurrent.CopyOnWriteArrayList<>();
                var lc = ListenerConfig.builder().session(listener).sessionConfig(request -> own).limits(ListenerLimits.builder().pendingJoinTimeout(known ? other : due).build())
                        .onReject(i -> reasons.add(i.reason())).rejection(RejectInfo.Action.STALL).build();
                try (var l = Zmux.listener(lc).serve(NetworkTest.any());
                     var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config(loops).build()); var s = l.accept(WAIT)) {
                    try (SocketChannel ch = SocketChannel.open(l.localAddress())) {
                        byte[] h = forged(c, 20);
                        if (!known) h[8] ^= 1; // the Locator
                        ch.write(ByteBuffer.wrap(h));
                        stalls(loops, clock, ch, reasons, known ? "auth" : "unknown_locator", due);
                    }
                    assertEquals(1, s.pipes().size());
                }
            }
        }
    }

    /** A Hello whose Suite this implementation lacks does not parse: OnReject as malformed, the same stall. */
    @Test void aSuiteOfNoImplementationIsMalformed() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var clock = new ManualClock();
            var due = Duration.ofMillis(800);
            ZmuxConfig cfg = config(loops).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            List<String> reasons = new java.util.concurrent.CopyOnWriteArrayList<>();
            var lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().pendingJoinTimeout(due).build())
                    .onReject(i -> reasons.add(i.reason())).rejection(RejectInfo.Action.STALL).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config(loops).build()); var unused = l.accept(WAIT);
                 SocketChannel ch = SocketChannel.open(l.localAddress())) {
                byte[] h = helloFor(c, 20, Mode.SEALED, new byte[0], null);
                h[1] = 3; // an unassigned Suite
                ch.write(ByteBuffer.wrap(h));
                stalls(loops, clock, ch, reasons, "malformed", due);
            }
        }
    }

    /** A source over its bound of carriers waiting to authenticate goes to OnReject as pending_limit, and is closed. */
    @Test void aSourceOverItsPendingLimitIsARejection() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            List<RejectInfo> infos = new java.util.concurrent.CopyOnWriteArrayList<>();
            var lc = ListenerConfig.builder().session(config(loops)
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(new ManualClock().domain()).build()).build()).limits(ListenerLimits.builder().maxPendingPerSource(2).build())
                    .onReject(i -> infos.add(i)).rejection(RejectInfo.Action.STALL).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any()); SocketChannel unused = SocketChannel.open(l.localAddress());
                 SocketChannel unused2 = SocketChannel.open(l.localAddress())) {
                until("both source slots are taken", () -> l.stats().peakPending() == 2);
                try (SocketChannel ch = SocketChannel.open(l.localAddress())) {
                    silentEnd(ch); // at once: the source has no slot to stall in, and no deadline passes
                }
                assertEquals(1, infos.size());
                assertEquals("pending_limit", infos.getFirst().reason());
                assertEquals(0, infos.getFirst().profile());
            }
        }
    }

    /** A known Locator declined under memory pressure goes to OnReject as memory_pressure. */
    @Test void aJoinDeclinedUnderPressureIsARejection() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = config(loops).timeouts(Timeouts.builder().noMaxIdleTimeout().build()).build();
            var pressure = new java.util.concurrent.CompletableFuture<Void>();
            var rejected = new java.util.concurrent.CompletableFuture<String>();
            var lc = ListenerConfig.builder().session(cfg).memoryBudget(
                    MemoryBudget.unlimited().onPressure(event -> { if (event.pressure()) pressure.complete(null); }))
                    .onReject(i -> rejected.complete(i.reason())).rejection(RejectInfo.Action.CLOSE).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                // Take the sample on the loop that owns the only session, before any
                // new carrier or stream can change the reservation.
                var limited = new java.util.concurrent.CompletableFuture<Void>();
                assertTrue(s.driver.post(() -> {
                    try {
                        var budget = s.core.sharedBudget();
                        // Pressure starts once a new session no longer fits: sample with room for many.
                        long room = 64L << 20;
                        assertTrue(budget.tryCharge(room));
                        long stale = budget.used();
                        budget.release(room);
                        lc.memoryBudget().setLimit(stale);
                        assertFalse(budget.pressure(), "released backing makes the earlier sample stale");
                        lc.memoryBudget().setLimit(l.adapter().memoryUsed());
                        limited.complete(null);
                    } catch (RuntimeException | AssertionError error) {
                        limited.completeExceptionally(error);
                    }
                }));
                limited.get(5, java.util.concurrent.TimeUnit.SECONDS);
                pressure.get(5, java.util.concurrent.TimeUnit.SECONDS);
                try (var ch = SocketChannel.open(l.localAddress())) {
                    ByteBuffer hello = ByteBuffer.wrap(helloFor(c, 20, Mode.SEALED, new byte[0], null));
                    while (hello.hasRemaining()) ch.write(hello);
                    assertEquals("memory_pressure", rejected.get(5, java.util.concurrent.TimeUnit.SECONDS));
                    assertEquals(-1, ch.read(ByteBuffer.allocate(1)));
                }
            }
        }
    }

    /** The session's pendingPeerJoins bounds a session's Unconfirmed carriers: one more closes the oldest. */
    @Test void pendingPeerJoinsEvictsTheOldestUnconfirmed() throws Exception {
        // HS-24.
        assertEquals(4, CapacityLimits.defaults().pendingPeerJoins());
        assertThrows(IllegalArgumentException.class, () -> CapacityLimits.builder().steadyAttachments(4)
                        .joinHeadroom(CapacityLimits.DEFAULT_JOIN_HEADROOM).localCarriers(0)
                        .pendingPeerJoins(-1).build());
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = config(loops).multipath(paths().steadyAttachments(4).joinHeadroom(CapacityLimits.DEFAULT_JOIN_HEADROOM).localCarriers(0).pendingPeerJoins(2).build()).build();
            var lc = ListenerConfig.builder().session(cfg).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var unused = l.accept(WAIT)) {
                SocketChannel[] held = new SocketChannel[3];
                try {
                    for (int i = 0; i < held.length; i++) {
                        held[i] = SocketChannel.open(l.localAddress());
                        held[i].write(ByteBuffer.wrap(helloFor(c, 20 + 2L * i, Mode.SEALED, new byte[0], null)));
                        LeadingParameters.skip(held[i]);
                        assertTrue(held[i].read(ByteBuffer.allocate(4096)) > 0, "a Reply");
                    }
                    assertEquals(-1, held[0].read(ByteBuffer.allocate(64)), "the oldest is evicted");
                    // A session limit, not an unexplained rejection: counted refused only.
                    until("the eviction is counted", () -> l.stats().refused() == 1);
                    assertEquals(0, l.stats().rejected());
                    for (int i = 1; i < held.length; i++) {
                        held[i].configureBlocking(false);
                        assertEquals(0, held[i].read(ByteBuffer.allocate(64)), "carrier " + i + " is kept");
                    }
                } finally {
                    for (SocketChannel ch : held) if (ch != null) ch.close();
                }
            }
        }
    }

    /** Hold the Confirm write report until the local deadline has conclusively won. */
    @Test void lateConfirmWriteCannotReviveAnExpiredJoin() throws Exception {
        var held = new java.util.concurrent.CompletableFuture<PipeWriter.Completion>();
        var clock = ManualClock.eagerHost();
        var timeout = Duration.ofMillis(500);
        try (EventLoops loops = EventLoops.create(2); var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var server = config(loops).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            var client = config(loops)
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .timeouts(Timeouts.builder().joinTimeout(timeout).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(server)).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, client); var s = listener.accept(WAIT)) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(null));
                var writes = new java.util.concurrent.atomic.AtomicInteger();
                PipeWriter late = new PipeWriter() {
                    @Override public void write(OutboundBatch b, Completion done) {
                        if (writes.incrementAndGet() == 2) held.complete(done);
                        else pair[0].writer().write(b, done);
                    }
                    @Override public void close() { pair[0].writer().close(); }
                };
                // Let the joiner's session timer expire, independently of the blocking API's caller deadline.
                var options = PeerAttachedTest.NO_WAIT;
                var attempt = c.driver.addPipe(PipeIo.of(pair[0].reader(), late), options.join());
                var pipe = c.joinCarrier(attempt, options, Long.MAX_VALUE);
                var completion = held.get(5, java.util.concurrent.TimeUnit.SECONDS);
                JoinTimeoutException expired;
                try {
                    assertFalse(attempt.confirmation().isDone());
                    clock.advance(timeout.toNanos());
                    expired = assertThrows(JoinTimeoutException.class, pipe::awaitAttached);
                } finally { completion.completed(); }
                SessionTestSupport.afterRound(c);
                assertSame(expired, assertThrows(JoinTimeoutException.class, pipe::awaitAttached));
                SessionTestSupport.inactive(pipe);
                // The bulk echo still needs pacing and delayed ACK timers on the surviving pipe.
                CacheHostSupport.awaitPumped(clock, java.util.concurrent.CompletableFuture.runAsync(() -> {
                    try { alive(c, s); }
                    catch (Exception failure) { throw new java.util.concurrent.CompletionException(failure); }
                }, workers));
                // No more clock steps: don't wait for a graceful close on the frozen sessions.
                c.abort(0, "");
                s.abort(0, "");
            }
        }
    }
    private static MultipathConfig.Builder paths() {
        return MultipathConfig.builder().pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build());
    }
}
