package io.zmux;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.internal.core.CarrierAdmission;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.seal.Seal;
import io.zmux.seal.SealTestAccess;
import io.zmux.seal.ServerConfig;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The listener's parameters go out at the earliest point the carrier allows, fixed by local
 * configuration (the per-peer session configuration included) and randomness, never by received
 * bytes (SPEC.md Section 6.1 rule 4): with a TLS carrier at completion, in seal message 2 of a
 * Profile with a pre-shared key, at completion in Profile 4.
 */
@Timeout(60)
class EarlyParametersTest {
    /** The parameters of a complete first record of a byte stream. */
    static TransportParams parameters(byte[] record) throws Exception {
        ByteBuffer b = ByteBuffer.wrap(record);
        var cl = CarrierAdmission.classify(b, 0, record.length, 65535);
        assertEquals(CarrierAdmission.Kind.SESSION, cl.kind(), "a parameters record");
        int at = VarInt.lengthOf(b.get(0));
        at += VarInt.lengthOf(b.get(at)); // the frame type
        int len = (int) VarInt.get(b, at, record.length);
        at += VarInt.lengthOf(b.get(at));
        return TransportParams.decode(b, at, len);
    }

    /** Reads the server's first record from in, before anything was sent on the carrier. */
    private static byte[] firstRecord(InputStream in) throws Exception {
        var got = new ByteArrayOutputStream();
        while (true) {
            int c = in.read();
            if (c < 0) throw new java.io.EOFException();
            got.write(c);
            byte[] b = got.toByteArray();
            var cl = CarrierAdmission.classify(ByteBuffer.wrap(b), 0, b.length, 65535);
            if (cl.kind() == CarrierAdmission.Kind.SESSION && cl.firstRecordLength() == b.length) return b;
        }
    }

    @Test void aPerPeerConfigurationChosenByServerNameShapesTheParametersSentAtCompletion() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var base = ZmuxConfig.builder().eventLoops(loops);
            var a = base.maxIdleTimeout(Duration.ofSeconds(31)).build();
            var b = ZmuxConfig.builder().eventLoops(loops).maxIdleTimeout(Duration.ofSeconds(37)).build();
            var asked = new CopyOnWriteArrayList<String>();
            var lc = ListenerConfig.builder().session(b).tls(TlsOptions.server(TestTls.server()))
                    .sessionConfigs((info, admitted) -> { asked.add(info.serverName()); return "a.test".equals(info.serverName()) ? a : b; }).build();
            try (var l = Zmux.listen(NetworkTest.any(), lc)) {
                for (String name : new String[] {"a.test", "b.test"}) {
                    var addr = l.localAddress();
                    try (var sock = (javax.net.ssl.SSLSocket) TestTls.client().getSocketFactory().createSocket(addr.getAddress(), addr.getPort())) {
                        var p = sock.getSSLParameters();
                        p.setServerNames(List.of(new javax.net.ssl.SNIHostName(name)));
                        sock.setSSLParameters(p);
                        sock.setSoTimeout(5000);
                        sock.startHandshake();
                        // Nothing sent: the parameters come at completion, from the configuration the hook chose.
                        var params = parameters(firstRecord(sock.getInputStream()));
                        assertEquals(name.equals("a.test") ? 31_000 : 37_000, params.maxIdleTimeoutMillis, name);
                        sock.getSession().invalidate(); // the next carrier makes a full handshake, with its own server name
                    }
                }
                assertEquals(List.of("a.test", "b.test"), asked, "asked once per carrier, before classification");
            }
        }
    }

    private static ServerConfig sealServer() {
        return ServerConfig.builder(SealTest.gate(null), SealTest.NODE).allowRecordMode((c, m, p) -> true).build();
    }

    @Test void aPreSharedKeyProfileCarriesTheParametersInMessageTwo() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = SealTest.sessions(loops).allowRecordMode((c, m, p) -> true).build();
            var lc = ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(sealServer())).build();
            try (var l = Zmux.listen(NetworkTest.any(), lc); SocketChannel ch = SocketChannel.open(l.localAddress())) {
                SealTestAccess.handshakeUpToFinish(ch);
                byte[] first = SealTestAccess.heldFirstBytes();
                assertNotNull(first, "message 2 carries the parameters");
                assertTrue(parameters(first).maxIdleTimeoutMillis > 0);
            }
        }
    }

    @Test void profileFourSendsTheParametersAtCompletion() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = SealTest.sessions(loops).allowRecordMode((c, m, p) -> true).build();
            var server = ServerConfig.builder(SealTest.gate(null), SealTest.NODE).allowRecordMode((c, m, p) -> true)
                    .acceptedProfiles(io.zmux.seal.Profile.XXHFS_CHACHA, io.zmux.seal.Profile.XXHFS_AES).build();
            var lc = ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(server)).build();
            try (var l = Zmux.listen(NetworkTest.any(), lc); SocketChannel ch = SocketChannel.open(l.localAddress())) {
                assertNull(SealTestAccess.profileFourReplyFirstBytes(ch), "message 2 of XXhfs knows no carrier first bytes");
            }
        }
    }

    @Test void aLocatorInMessageTwoIsUnusableBeforeMessageThree() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = SealTest.sessions(loops).allowRecordMode((c, m, p) -> true)
                    .sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(4))).build();
            var reasons = new CopyOnWriteArrayList<String>();
            var lc = ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(sealServer()))
                    .onReject(i -> reasons.add(i.reason())).build();
            try (var l = Zmux.listen(NetworkTest.any(), lc); SocketChannel ch = SocketChannel.open(l.localAddress())) {
                SealTestAccess.handshakeUpToFinish(ch);
                byte[] first = SealTestAccess.heldFirstBytes();
                assertNotNull(first);
                byte[] locator = parameters(first).locator;
                assertNotNull(locator, "a multipath session's Locator");
                // Message 3 not sent: the Locator is pending and admits no pipe; a Join for it waits.
                try (SocketChannel join = SocketChannel.open(l.localAddress())) {
                    var j = io.zmux.internal.join.Joiner.create(io.zmux.internal.join.Suite.AES, io.zmux.internal.join.Mode.SEALED,
                            io.zmux.internal.join.Framing.STREAM, locator, new byte[32], new byte[0]);
                    byte[] hello = j.writeHello(new io.zmux.internal.join.HelloPayload(new io.zmux.internal.join.JoinPipe(2, 2, 0, 0, 0), null, 0));
                    join.write(ByteBuffer.wrap(hello));
                    ListenerEntryTest.await(() -> l.hub.joinsAwaitingLocator() == 1);
                    assertTrue(reasons.isEmpty(), "nothing decided before the presentation is settled");
                    // The Establish ends without message 3: the presentation is dropped and the Join refused.
                    ch.shutdownOutput();
                    ListenerEntryTest.await(() -> reasons.contains("unknown_locator"));
                }
                assertArrayEquals(new String[] {"unknown_locator"}, reasons.toArray(String[]::new));
            }
        }
    }

    /** The records after the parameters until the carrier ends, as bytes. */
    private static byte[] rest(java.io.InputStream in) throws Exception {
        var got = new ByteArrayOutputStream();
        byte[] b = new byte[4096];
        try {
            for (int n; (n = in.read(b)) > 0; ) got.write(b, 0, n);
        } catch (java.io.IOException reset) { /* An abortive end is an end. */ }
        return got.toByteArray();
    }

    /** A record that holds CONNECTION_CLOSE with NO_ERROR, after an optional padding of other records. */
    private static void assertNoErrorClose(byte[] after) {
        assertTrue(after.length > 2, "a CONNECTION_CLOSE follows the parameters");
        ByteBuffer b = ByteBuffer.wrap(after);
        int at = VarInt.lengthOf(b.get(0));
        assertEquals(io.zmux.internal.wire.FrameType.CLOSE_TRANSPORT, VarInt.get(b, at, after.length), "CONNECTION_CLOSE");
        at += VarInt.lengthOf(b.get(at));
        assertEquals(0, VarInt.get(b, at, after.length), "NO_ERROR");
    }

    @Test void aCarrierRefusedAfterItsParametersGetsConnectionCloseFirst() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().eventLoops(loops).build();
            try (var l = Zmux.listen(NetworkTest.any(), ListenerConfig.of(cfg));
                 var sock = new java.net.Socket(l.localAddress().getAddress(), l.localAddress().getPort())) {
                sock.setSoTimeout(5000);
                parameters(firstRecord(sock.getInputStream()));
                // Not zmux: refused at classification, after the parameters it already has.
                sock.getOutputStream().write("GET / HTTP/1.1\r\n\r\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                assertNoErrorClose(rest(sock.getInputStream()));
            }
        }
    }

    @Test void aListenerClosingBeforeClassificationSendsConnectionCloseAfterTheParameters() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().eventLoops(loops).build();
            var l = Zmux.listen(NetworkTest.any(), ListenerConfig.of(cfg));
            try (var sock = new java.net.Socket(l.localAddress().getAddress(), l.localAddress().getPort())) {
                sock.setSoTimeout(5000);
                parameters(firstRecord(sock.getInputStream()));
                l.close();
                assertNoErrorClose(rest(sock.getInputStream()));
            } finally {
                l.close();
            }
        }
    }

    @Test void closeBeforeClassificationReachesTheClient() throws Exception {
        closeDuringPresentation(false);
    }

    @Test void closeAfterClassificationReachesTheClient() throws Exception {
        closeDuringPresentation(true);
    }

    private static void closeDuringPresentation(boolean classify) throws Exception {
        var reader = new java.util.concurrent.CompletableFuture<io.zmux.carrier.PipeReader.Sink>();
        var readerClosed = new java.util.concurrent.CompletableFuture<Void>();
        var writes = new java.util.concurrent.LinkedBlockingQueue<PendingWrite>();
        var outstanding = new java.util.concurrent.atomic.AtomicReference<io.zmux.carrier.PipeWriter.Completion>();
        var input = new io.zmux.carrier.PipeReader() {
            @Override public void start(Sink sink) { reader.complete(sink); }
            @Override public void close() { readerClosed.complete(null); }
        };
        var output = new io.zmux.carrier.PipeWriter() {
            @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
                ByteBuffer copy = ByteBuffer.allocate(batch.bytes());
                for (int i = 0; i < batch.segmentCount(); i++) copy.put(batch.segment(i));
                outstanding.set(done);
                writes.add(new PendingWrite(copy.array(), () -> {
                    if (outstanding.compareAndSet(done, null)) done.completed();
                }));
            }

            @Override public void close() {
                var done = outstanding.getAndSet(null);
                if (done != null) done.failed(new java.io.EOFException());
            }
        };
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().eventLoops(loops).build();
            var listener = Zmux.listen(NetworkTest.any(), ListenerConfig.of(cfg));
            try {
                listener.adapter().handle(io.zmux.carrier.PipeIo.of(input, output), JoinHint.inBand(TestAddr.peer("client")));
                var sink = reader.get(5, java.util.concurrent.TimeUnit.SECONDS);
                var first = writes.poll(5, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(first, "parameters write");
                parameters(first.bytes());
                if (classify) sink.onLent(ByteBuffer.wrap(first.bytes()), () -> {});
                var loop = loops.next();
                syncLoop(loop);
                listener.close();
                syncLoop(loop);
                sink.onLent(ByteBuffer.wrap(new byte[16]), () -> {});
                first.complete().run();
                var close = writes.poll(5, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(close, "the pending parameters write must be followed by CONNECTION_CLOSE");
                assertNoErrorClose(close.bytes());
                close.complete().run();
                syncLoop(loop);
                assertTrue(!readerClosed.isDone(), "the receiving half must stay open until peer EOF");
                sink.onEnd();
                readerClosed.get(5, java.util.concurrent.TimeUnit.SECONDS);
            } finally {
                listener.close();
            }
        }
    }

    private record PendingWrite(byte[] bytes, Runnable complete) {}

    private static void syncLoop(io.zmux.internal.loop.EventLoop loop) throws Exception {
        var arrived = new java.util.concurrent.CompletableFuture<Void>();
        loop.execute(() -> arrived.complete(null));
        arrived.get(5, java.util.concurrent.TimeUnit.SECONDS);
    }

    @Test void aShapedSessionSendsItsParametersThroughItsFirstRecordPlan() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().eventLoops(loops).shaper(ShapingTest.firstDelay(50_000_000L, false)).build();
            try (var l = Zmux.listen(NetworkTest.any(), ListenerConfig.of(cfg));
                 var sock = new java.net.Socket(l.localAddress().getAddress(), l.localAddress().getPort())) {
                sock.setSoTimeout(5000);
                // Nothing sent: the shaped first record, held by its plan, still comes before any.
                assertTrue(parameters(firstRecord(sock.getInputStream())).maxIdleTimeoutMillis > 0);
            }
        }
    }

    @Test void aPerPeerConfigurationChosenByPskIdentityShapesTheParametersOfMessageTwo() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig a = SealTest.sessions(loops).allowRecordMode((c, m, p) -> true).maxIdleTimeout(Duration.ofSeconds(31)).build();
            ZmuxConfig b = SealTest.sessions(loops).allowRecordMode((c, m, p) -> true).maxIdleTimeout(Duration.ofSeconds(37)).build();
            var seen = new CopyOnWriteArrayList<Boolean>();
            var lc = ListenerConfig.builder().session(b).inboundTransform(Seal.server(sealServer()))
                    .sessionConfigs((info, admitted) -> {
                        boolean known = info.sealPskIdentity().map(id -> java.util.Arrays.equals(id, SealTest.HP.handle())).orElse(false);
                        seen.add(known);
                        return known ? a : b;
                    }).build();
            try (var l = Zmux.listen(NetworkTest.any(), lc); SocketChannel ch = SocketChannel.open(l.localAddress())) {
                SealTestAccess.handshakeUpToFinish(ch);
                assertEquals(31_000, parameters(SealTestAccess.heldFirstBytes()).maxIdleTimeoutMillis);
                assertEquals(List.of(true), seen, "asked once, with the identity of message 1");
            }
        }
    }

    @Test void aSealCarrierRefusedAfterTheParametersOfMessageTwoGetsConnectionClose() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = SealTest.sessions(loops).allowRecordMode((c, m, p) -> true).build();
            var lc = ListenerConfig.builder().session(cfg).inboundTransform(Seal.server(sealServer())).build();
            try (var l = Zmux.listen(NetworkTest.any(), lc); SocketChannel ch = SocketChannel.open(l.localAddress())) {
                SealTestAccess.handshakeUpToFinish(ch);
                assertNotNull(SealTestAccess.heldFirstBytes());
                SealTestAccess.finishWith(ch, null);
                // A Trusted first pipe: what follows message 3 is plain records. Not zmux: refused.
                ch.write(ByteBuffer.wrap("GET / HTTP/1.1\r\n\r\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
                assertNoErrorClose(rest(ch.socket().getInputStream()));
            }
        }
    }

    @Test void aMessageCarrierTakesTheParametersOfMessageTwoARecordEach() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            // Hold the listener's first-record timeout while the client returns from Establish.
            // The sessions need their own running timers for the echo.
            var clock = new ManualClock();
            var sessions = SealTest.sessions(loops).allowRecordMode((c, m, p) -> true);
            var cfg = sessions.build();
            var lc = ListenerConfig.builder().session(sessions.clockDomain(clock.domain()).build())
                    .sessionConfigs((info, admitted) -> cfg).inboundTransform(Seal.server(sealServer())).build();
            try (var l = Zmux.listener(lc)) {
                for (var mode : new RecordMode[] {RecordMode.SEALED, RecordMode.TRUSTED}) {
                    var pair = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.MESSAGES);
                    l.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("client")));
                    var established = SealTest.establish(pair[0], SealTest.client().mode(mode).build());
                    clock.whenDueBy(lc.firstRecordTimeout().toNanos()).get(5, java.util.concurrent.TimeUnit.SECONDS);
                    try (var c = Zmux.open(established, Role.CLIENT, cfg);
                         var s = l.accept(Duration.ofSeconds(10))) {
                        SealTest.echo(c, s);
                    }
                }
            }
        }
    }

    /** The length the last measured record would have without shaping: its Size and its parameters frame alone. */
    private record FirstRecordSize(int onWire, int unshaped) {}

    /** The wire length of a record holding only the parameters frame that record holds first. */
    static int unshapedLength(byte[] record) {
        ByteBuffer b = ByteBuffer.wrap(record);
        int at = VarInt.lengthOf(b.get(0));
        int type = VarInt.lengthOf(b.get(at));
        int lenField = VarInt.lengthOf(b.get(at + type));
        int frame = type + lenField + (int) VarInt.get(b, at + type, record.length);
        return VarInt.length(frame) + frame;
    }

    /** The wire length of the listener's first record, the parameters, with the session shaped by f under limits. */
    private static FirstRecordSize shapedFirstRecord(io.zmux.shaping.ShaperFactory f, io.zmux.shaping.ShapingBudget budget) throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            // A fixed session clock: the overhead ledger is a function of it alone.
            var b = ZmuxConfig.builder().eventLoops(loops).clockDomain(new ManualClock().domain());
            if (f != null) {
                b.shaper(f).shapingBudget(() -> budget);
            }
            try (var l = Zmux.listen(NetworkTest.any(), ListenerConfig.of(b.build()));
                 var sock = new java.net.Socket(l.localAddress().getAddress(), l.localAddress().getPort())) {
                sock.setSoTimeout(5000);
                byte[] record = firstRecord(sock.getInputStream());
                parameters(record);
                return new FirstRecordSize(record.length, unshapedLength(record));
            }
        }
    }

    @Test void aShapedParametersRecordIsMeasuredOnTheWire() throws Exception {
        // A budget that never caps: the record is exactly pad_to on the wire, its Size field
        // included (a plain TCP carrier: no AEAD, no carrier framing).
        var open = TestBudgets.window(10, 1_000_000, 1_000_000, Duration.ofMillis(2));
        assertEquals(300, shapedFirstRecord(ShapingTest.planShaper(p -> p.padTo(300)), open).onWire());
        // A budget that caps: 20 bytes of added overhead, whatever the baseline.
        var tight = TestBudgets.window(10, 0, 20, Duration.ofMillis(2));
        var capped = shapedFirstRecord(ShapingTest.planShaper(p -> p.padTo(300)), tight);
        assertEquals(capped.unshaped() + CAPPED_EXTRA, capped.onWire(), "the cap truncates the padding exactly");
    }

    /** The overhead the 20-byte floor lets the first record add, as measured on the wire. */
    private static final int CAPPED_EXTRA = 20;
}
