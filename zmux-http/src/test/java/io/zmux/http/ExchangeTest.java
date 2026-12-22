package io.zmux.http;

import static org.junit.jupiter.api.Assertions.*;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.ZmuxSession;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The exchange carrier's server and client. */
@Timeout(120)
class ExchangeTest {
    static final HexFormat HEX = HexFormat.of();
    static final SecureRandom RANDOM = new SecureRandom();
    static final byte[] PSK = new byte[32];
    static { Arrays.fill(PSK, (byte) 9); }

    static ExchangeConfig.Builder cfg() { return ExchangeConfig.builder(PSK); }

    record Resp(int status, byte[] body) {
        int flags() { return body[Exchange.MAC] & 0xff; }
    }

    /** POSTs body on a connection of its own and reads the response. */
    static Resp post(URI u, byte[] body) throws IOException {
        try (Socket s = new Socket(u.getHost(), u.getPort())) {
            s.setSoTimeout(10_000);
            String head = "POST " + u.getRawPath() + " HTTP/1.1\r\nHost: " + u.getHost() + "\r\nContent-Length: " + body.length
                    + "\r\nConnection: close\r\n\r\n";
            s.getOutputStream().write(head.getBytes(StandardCharsets.ISO_8859_1));
            s.getOutputStream().write(body);
            s.getOutputStream().flush();
            InputStream in = new BufferedInputStream(s.getInputStream());
            TestProxy.Head h = TestProxy.head(in);
            return new Resp(h.status(), TestProxy.body(in, h, true, 0));
        }
    }

    private static final int RAW_TIME = 1767225600;

    private static void installRawClock(Fixture fixture) {
        fixture.endpoint.exchange.seconds = () -> RAW_TIME;
    }

    static byte[] request(byte[] psk, byte[] cid, int kind, int flags, long seq, long ack, int time, byte[] nonce, byte[] data) {
        var key = Exchange.key(psk, cid);
        var sealed = Exchange.seal(key, cid, kind, flags, seq, ack, time, nonce, ByteBuffer.wrap(data));
        byte[] out = new byte[Exchange.REQ_OVERHEAD + data.length];
        sealed.header().get(out, 0, Exchange.HDR);
        System.arraycopy(data, 0, out, Exchange.HDR, data.length);
        sealed.dataMac().get(out, Exchange.HDR + data.length, Exchange.MAC);
        return out;
    }

    /** A client of one carrier sending raw requests. */
    static final class Raw {
        final URI u;
        final byte[] psk;
        final byte[] cid = new byte[Exchange.CID];

        Raw(Fixture fixture, byte[] psk) {
            u = fixture.base;
            this.psk = psk;
            installRawClock(fixture);
            RANDOM.nextBytes(cid);
        }

        Resp send(int kind, int flags, long seq, long ack, byte[] data, boolean corrupt) throws IOException {
            byte[] nonce = new byte[Exchange.NONCE];
            RANDOM.nextBytes(nonce);
            byte[] b = request(psk, cid, kind, flags, seq, ack, RAW_TIME, nonce, data);
            if (corrupt) b[Exchange.HDR - 1] ^= 1; // the Header MAC
            Resp r = post(u, b);
            if (r.status == 200) {
                // The response MAC binds it to this request.
                var key = Exchange.key(psk, cid);
                ByteBuffer d = ByteBuffer.wrap(r.body, Exchange.RESP_HDR, r.body.length - Exchange.RESP_HDR);
                assertArrayEquals(key.responseMac(cid, kind, seq, nonce, r.flags(), d), Arrays.copyOf(r.body, Exchange.MAC));
            }
            return r;
        }

        int flags(int kind, int flags, long seq, long ack, byte[] data) throws IOException {
            Resp r = send(kind, flags, seq, ack, data, false);
            assertEquals(200, r.status);
            return r.flags();
        }
    }

    static final byte[] NONE = new byte[0];

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void carrierEndWithdrawsUnreadTransformAfterItsOpeningPostEnded(boolean peerClose) throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var pending = new java.util.concurrent.CompletableFuture<io.zmux.carrier.PipeIo>();
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().noHandshakeTimeout().maxPendingPerSource(2).build())
                .inboundTransform((io, ctx) -> { entered.countDown(); return pending; }), b -> b.exchange(cfg().idleTimeout(Duration.ofMillis(peerClose ? 5000 : 500)).build()), false, null)) {
            Raw raw = new Raw(f, PSK);
            assertEquals(0, raw.flags(Exchange.KIND_UP, 0, 0, 0, new byte[]{1}));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertFalse(pending.isDone());
            if (peerClose) assertEquals(0, raw.flags(Exchange.KIND_CLOSE, 0, 0, 0, NONE));
            assertThrows(java.util.concurrent.CancellationException.class, () -> pending.get(5, TimeUnit.SECONDS));
        }
    }

    @Test void vectorsThroughTheServer() throws Exception {
        String[][] vecs = {
            {"", ExchangeWireTest.UP_PLAIN, ExchangeWireTest.UP_RESP_PLAIN},
            {"6b".repeat(32), ExchangeWireTest.UP_PSK, ExchangeWireTest.UP_RESP_PSK},
        };
        for (String[] v : vecs) {
            byte[] psk = HEX.parseHex(v[0]);
            var c = psk.length == 0 ? ExchangeConfig.builder(new byte[32]) : ExchangeConfig.builder(psk);
            try (var f = Fixture.plain(b -> b.exchange(c.build()))) {
                f.endpoint.exchange.seconds = () -> 1767225600L;
                Resp r = post(f.base, HEX.parseHex(v[1]));
                assertEquals(200, r.status);
                assertEquals(v[2], HEX.formatHex(r.body));
                // The same request again repeats its nonce: not authenticated, so the host's.
                assertEquals(404, post(f.base, HEX.parseHex(v[1])).status);
                // Outside the time window: the host's.
                f.endpoint.exchange.seconds = () -> 1767225600L + 61;
                byte[] cid = HEX.parseHex("000102030405060708090a0b0c0d0e0f"), nonce = new byte[Exchange.NONCE];
                RANDOM.nextBytes(nonce);
                byte[] late = request(psk, cid, Exchange.KIND_UP, 0, 1, 0, 1767225600, nonce, NONE);
                assertEquals(404, post(f.base, late).status);
                f.endpoint.exchange.seconds = () -> 1767225600L + 60;
                assertEquals(200, post(f.base, late).status, "within the window");
            }
        }
    }

    /** Drives a partial request through the real router on a frozen Netty event loop. */
    private static final class PartialPost implements AutoCloseable {
        final EmbeddedChannel channel = new EmbeddedChannel();

        PartialPost(Fixture fixture, byte[] body, int prefixLength, HostHandler host) {
            channel.freezeTime();
            channel.attr(HttpEndpoint.SOURCE).set(new InetSocketAddress("127.0.0.1", 1));
            channel.pipeline().addLast(new Router(fixture.endpoint));
            if (host != null) channel.pipeline().addLast(host);
            var request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, fixture.base.getRawPath());
            HttpUtil.setContentLength(request, body.length);
            channel.writeInbound(request, new DefaultHttpContent(Unpooled.wrappedBuffer(body, 0, prefixLength)));
        }

        void advance(Duration elapsed) {
            channel.advanceTimeBy(elapsed.toNanos(), TimeUnit.NANOSECONDS);
            channel.runScheduledPendingTasks();
        }

        Resp finish(byte[] body, int start) {
            channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(body, start, body.length - start)));
            return response();
        }

        Resp response() {
            FullHttpResponse response = channel.readOutbound();
            assertNotNull(response);
            try {
                return new Resp(response.status().code(), ByteBufUtil.getBytes(response.content()));
            } finally {
                response.release();
            }
        }

        @Override public void close() { channel.finishAndReleaseAll(); }
    }

    /** The answer to a request that comes whole while time stands still. */
    private static Resp whole(Fixture fixture, byte[] body, HostHandler host) {
        try (var post = new PartialPost(fixture, body, 30, host)) { return post.finish(body, 30); }
    }

    /** A listener time that passes only when the test says so. */
    private static final class HeldClock implements io.zmux.ClockDomain.Source {
        private record Timer(long at, Runnable task) {}
        private final List<Timer> timers = new ArrayList<>();
        private long now;

        @Override public synchronized long nanoTime() { return now; }
        @Override public java.time.Instant wallTime() { return java.time.Instant.EPOCH.plusNanos(nanoTime()); }
        @Override public synchronized Runnable schedule(long delay, Runnable task) {
            var timer = new Timer(now + delay, task);
            timers.add(timer);
            return () -> { synchronized (this) { timers.remove(timer); } };
        }

        void advance(Duration by) {
            List<Timer> due;
            synchronized (this) {
                now += by.toNanos();
                long reached = now;
                due = timers.stream().filter(t -> t.at() <= reached).toList();
                timers.removeAll(due);
            }
            due.forEach(t -> t.task().run());
        }
    }

    static byte[] fresh(Fixture fixture, byte[] cid, int kind, long seq, byte[] data) {
        byte[] nonce = new byte[Exchange.NONCE];
        RANDOM.nextBytes(nonce);
        installRawClock(fixture);
        return request(PSK, cid, kind, 0, seq, 0, RAW_TIME, nonce, data);
    }

    static byte[] newCid() { byte[] cid = new byte[Exchange.CID]; RANDOM.nextBytes(cid); return cid; }

    /**
     * Section 7.1: the authentication header within the first-record timeout, else the host's
     * with every byte replayed; the body after it within the handshake timeout; a failure after
     * the header is a status other than 200 without a body, and changes nothing.
     */
    @Test void theHeaderIsAuthenticatedBeforeTheBody() throws Exception {
        var seen = new java.util.concurrent.LinkedBlockingQueue<HostHandler.Seen>();
        var c = cfg().holdTime(Duration.ofMillis(50)).build();
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().handshakeTimeout(Duration.ofMillis(600)).firstRecordTimeout(Duration.ofMillis(300)).build()),
                b -> b.exchange(c), false, () -> new HostHandler(seen))) {
            // A header that is late: the host's, its bytes replayed in front of the rest.
            byte[] q = fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[100]);
            try (var post = new PartialPost(f, q, 30, new HostHandler(seen))) {
                post.advance(Duration.ofMillis(300));
                Resp response = post.finish(q, 30);
                assertEquals(200, response.status);
                assertEquals("host", new String(response.body, StandardCharsets.US_ASCII));
            }
            assertArrayEquals(q, seen.poll(5, TimeUnit.SECONDS).body());
            assertEquals(0, f.endpoint.exchange.live());
            // A header that does not verify: the host's, every byte replayed.
            byte[] bad = fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[10]);
            bad[3] ^= 1;
            assertEquals(200, whole(f, bad, new HostHandler(seen)).status);
            assertArrayEquals(bad, seen.poll(5, TimeUnit.SECONDS).body());
            // A Data Length that disagrees with Content-Length: the host's.
            byte[] longer = Arrays.copyOf(fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[10]), Exchange.REQ_OVERHEAD + 11);
            assertEquals(200, whole(f, longer, new HostHandler(seen)).status);
            assertArrayEquals(longer, seen.poll(5, TimeUnit.SECONDS).body());
            // An authenticated header whose Data MAC does not verify: refused without a body, nothing created.
            byte[] data = fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[10]);
            data[Exchange.HDR + 2] ^= 1;
            Resp r = whole(f, data, new HostHandler(seen));
            assertEquals(400, r.status);
            assertEquals(0, r.body.length);
            assertEquals(0, f.endpoint.exchange.live());
            // An authenticated header whose body does not arrive within the handshake timeout.
            byte[] slow = fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[100]);
            try (var post = new PartialPost(f, slow, Exchange.HDR + 10, new HostHandler(seen))) {
                post.advance(Duration.ofMillis(599));
                assertNull(post.channel.readOutbound(), "the authenticated body still has time");
                post.advance(Duration.ofMillis(1));
                Resp response = post.response();
                assertEquals(400, response.status);
                assertEquals(0, response.body.length);
            }
            assertEquals(0, f.endpoint.exchange.live());
            assertTrue(seen.isEmpty(), "authenticated requests never reach the host");
        }
    }

    /** Every request holds a slot of its source and of the listener from its arrival until its header is authenticated. */
    @Test void aRequestHoldsItsSlotsUntilItsHeaderIsAuthenticated() throws Exception {
        var c = cfg().holdTime(Duration.ofMillis(50)).build();
        for (boolean global : new boolean[] {false, true}) {
            try (var f = new Fixture(b -> b, b -> b.limits((global ? io.zmux.ListenerLimits.builder().maxPending(1) : io.zmux.ListenerLimits.builder().maxPendingPerSource(2)).firstRecordTimeout(Duration.ofSeconds(5)).build()),
                    b -> b.exchange(c), false, null)) {
                byte[] cid = newCid();
                // A request whose header is still arriving holds its slots.
                byte[] first = fresh(f, cid, Exchange.KIND_CLOSE, 0, NONE);
                byte[] second = fresh(f, newCid(), Exchange.KIND_CLOSE, 0, NONE);
                try (var firstPost = new PartialPost(f, first, 10, null);
                     var secondPost = global ? null : new PartialPost(f, second, 10, null)) {
                    long rejected = f.listener.stats().rejected(), refused = f.listener.stats().refused();
                    Resp busy = post(f.base, fresh(f, newCid(), Exchange.KIND_CLOSE, 0, NONE));
                    assertEquals(503, busy.status, "no slot left");
                    assertEquals(0, busy.body.length);
                    assertEquals(rejected, f.listener.stats().rejected());
                    assertEquals(refused + 1, f.listener.stats().refused());
                    assertEquals(200, firstPost.finish(first, 10).status);
                    if (secondPost != null) assertEquals(200, secondPost.finish(second, 10).status);
                }
                assertEquals(200, post(f.base, fresh(f, newCid(), Exchange.KIND_CLOSE, 0, NONE)).status, "served once the slot is back");
            }
        }
    }

    static void echo(Fixture f, ZmuxSession client, int n) throws Exception {
        try (ZmuxSession s = f.listener.accept(Duration.ofSeconds(10))) {
            assertNotNull(s);
            Fixture.exchange(client, s, n);
            Fixture.exchange(s, client, n);
        }
    }

    @Test void echoBinaryAndBase64() throws Exception {
        for (boolean b64 : new boolean[] {false, true}) {
            var c = cfg().base64(b64).upPieceSize(256 << 10).downPieceSize(256 << 10).holdTime(Duration.ofSeconds(2)).build();
            try (var f = Fixture.plain(b -> b.exchange(c)); var hc = f.client(b -> b)) {
                try (var s = Zmux.start(hc.dial(f.base.toString(), c), Role.CLIENT, f.config)) {
                    echo(f, s, 4 << 20);
                }
                waitFor(() -> f.endpoint.exchange.live() == 0, "the carrier ends with its session");
            }
        }
    }

    @Test void authenticatedExchangeRoutesFallbackAsHttpAndTakeoverAsItsStream() throws Exception {
        // HS-15.
        var seen = new java.util.concurrent.LinkedBlockingQueue<HostHandler.Seen>();
        var taken = new java.util.concurrent.LinkedBlockingQueue<io.zmux.Takeover>();
        var verdict = new java.util.concurrent.atomic.AtomicReference<>(io.zmux.Admission.Decision.FALLBACK);
        var adm = io.zmux.Admission.builder(16, io.zmux.Admission.Decider.immediate((info, prefix) -> {
            assertEquals(io.zmux.Admission.Stage.HEAD, info.stage());
            assertFalse(prefix.hasRemaining());
            return verdict.get();
        })).build();
        try (var f = new Fixture(b -> b, b -> b.admission(adm).fallback(t -> {
            t.detach();
            taken.add(t);
            return null;
        }), b -> b.exchange(cfg().build()), false, () -> new HostHandler(seen))) {
            byte[] q = fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[]{1, 2, 3});
            assertEquals("host", new String(post(f.base, q).body, StandardCharsets.US_ASCII));
            assertArrayEquals(q, seen.take().body());
            assertTrue(taken.isEmpty());
            verdict.set(io.zmux.Admission.Decision.TAKEOVER);
            var raw = new Raw(f, PSK);
            assertEquals(0, raw.flags(Exchange.KIND_UP, 0, 0, 0, new byte[]{'u', 'p'}));
            var t = taken.poll(5, TimeUnit.SECONDS);
            assertNotNull(t);
            var input = RequestTakeoverTest.reading(t.pipe().reader());
            assertEquals("up", RequestTakeoverTest.take(input, 2));
            t.pipe().reader().close();
            t.pipe().writer().close();
            assertEquals(0, raw.flags(Exchange.KIND_CLOSE, 0, 0, 0, NONE));
            assertTrue(seen.isEmpty());
        }
    }

    @Test void theAdmissionValueReachesTheCarriersSession() throws Exception {
        var c = cfg().holdTime(Duration.ofSeconds(2)).build();
        var adm = io.zmux.Admission.builder(0, io.zmux.Admission.Decider.immediate((info, prefix) -> io.zmux.Admission.Decision.accept(0, "tenant-7"))).build();
        try (var f = new Fixture(b -> b, b -> b.admission(adm), b -> b.exchange(c), false, null); var hc = f.client(b -> b)) {
            try (var _ = Zmux.start(hc.dial(f.base.toString(), c), Role.CLIENT, f.config);
                 ZmuxSession s = f.listener.accept(Duration.ofSeconds(10))) {
                assertNotNull(s);
                assertEquals(java.util.Optional.of("tenant-7"), s.admitted());
            }
        }
    }

    @Test void echoOverHttp2() throws Exception {
        var c = cfg().holdTime(Duration.ofSeconds(2)).build();
        try (var f = new Fixture(b -> b, b -> b, b -> b.exchange(c), true, null); var hc = f.client(b -> b)) {
            try (var s = Zmux.start(hc.dial(f.base.toString(), c), Role.CLIENT, f.config)) {
                echo(f, s, 1 << 20);
            }
        }
    }

    /** The server's answers that the end-to-end runs do not reach. */
    @Test void serverRules() throws Exception {
        byte[] k = "k".getBytes(StandardCharsets.US_ASCII);
        var c = ExchangeConfig.builder(k).downWindow(4).holdTime(Duration.ofMillis(50)).build();
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().firstRecordTimeout(Duration.ofSeconds(10)).build()), b -> b.exchange(c), false, null)) {
            var x = new Raw(f, k);
            assertEquals(404, x.send(Exchange.KIND_DOWN, 0, 0, 0, NONE, true).status, "a bad MAC goes to the host");
            assertEquals(0, f.endpoint.exchange.live(), "a request with a bad MAC created a carrier");
            assertEquals(0, x.flags(Exchange.KIND_DOWN, 0, 0, 0, NONE), "a held DOWN gets an empty piece");
            assertEquals(Exchange.FLAG_BUSY, x.flags(Exchange.KIND_DOWN, 0, 4, 0, NONE), "DOWN beyond the window");
            assertEquals(Exchange.FLAG_GONE, x.flags(Exchange.KIND_DOWN, 0, 1, 5, NONE), "Down Ack above the assigned pieces");
            assertEquals(Exchange.FLAG_GONE, x.flags(Exchange.KIND_UP, 0, 0, 0, NONE), "after the failure");
            // A valid MAC over a request that breaks the request rules (flags in a DOWN) fails a live carrier.
            var y = new Raw(f, k);
            assertEquals(0, y.flags(Exchange.KIND_DOWN, 0, 0, 0, NONE));
            assertEquals(Exchange.FLAG_GONE, y.flags(Exchange.KIND_DOWN, Exchange.FLAG_FIN, 1, 0, NONE));
            assertEquals(Exchange.FLAG_GONE, y.flags(Exchange.KIND_DOWN, 0, 1, 0, NONE));
            // A CLOSE for a carrier without state is processed; the carrier is gone afterwards.
            var z = new Raw(f, k);
            assertEquals(0, z.flags(Exchange.KIND_CLOSE, 0, 0, 0, "bye".getBytes(StandardCharsets.US_ASCII)));
            assertEquals(Exchange.FLAG_GONE, z.flags(Exchange.KIND_UP, 0, 0, 0, NONE));
            assertEquals(0, f.endpoint.exchange.live());
        }
    }

    /** Duplicated, reordered and out-of-room UP pieces. */
    @Test void uplinkOrderAndRoom() throws Exception {
        var c = cfg().upStoreLimit(2 << 20).holdTime(Duration.ofMillis(50)).build(); // 2 MiB: twice the 1 MiB limit
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().firstRecordTimeout(Duration.ofSeconds(10)).build()), b -> b.exchange(c), false, null)) {
            var x = new Raw(f, PSK);
            byte[] big = new byte[600_000];
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 1, 0, big), "out of order, within the room");
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 1, 0, big), "a repetition");
            assertEquals(Exchange.FLAG_BUSY, x.flags(Exchange.KIND_UP, 0, 2, 0, big), "out of order beyond the room");
            assertEquals(Exchange.FLAG_GONE, x.flags(Exchange.KIND_UP, Exchange.FLAG_FIN, 0, 0, NONE), "a FIN below a received piece");
        }
    }

    /** Out-of-order UP pieces count a fixed overhead each, so empty ones cannot be held without bound. */
    @Test void emptyOutOfOrderPiecesAreBounded() throws Exception {
        var c = cfg().upStoreLimit(2 << 20).holdTime(Duration.ofMillis(50)).build(); // out-of-order room: 1 MiB
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().firstRecordTimeout(Duration.ofSeconds(10)).build()), b -> b.exchange(c), false, null)) {
            var x = new Raw(f, PSK);
            int room = c.upStoreLimit() - Exchange.LIMIT;
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 1, 0, new byte[room - 4 * ExchangeServer.PIECE_COST]));
            for (int n = 2; n <= 4; n++) assertEquals(0, x.flags(Exchange.KIND_UP, 0, n, 0, NONE), "empty piece " + n);
            assertEquals(Exchange.FLAG_BUSY, x.flags(Exchange.KIND_UP, 0, 5, 0, NONE), "an empty piece beyond the room");
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 0, 0, NONE), "the piece zmux waits for still fits");
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 5, 0, NONE), "room again once the pieces are delivered");
        }
    }

    /**
     * Every request takes a slot of its source on arrival, and a request that creates a carrier
     * keeps it until the carrier enters a session: a request beyond the share is answered 503
     * and holds nothing; once the carrier gave its slot back, the next one is served.
     */
    @Test void requestsTakeTheSourcesPendingShare() throws Exception {
        var c = cfg().holdTime(Duration.ofMillis(50)).build();
        var clock = new HeldClock();
        try (var f = new Fixture(b -> b
                .runtime(io.zmux.RuntimeConfig.builder().clockDomain(new io.zmux.ClockDomain(clock)).build()), b -> b.limits(io.zmux.ListenerLimits.builder().maxPendingPerSource(2).firstRecordTimeout(Duration.ofSeconds(1)).build()), b -> b.exchange(c), false, null)) {
            var x = new Raw(f, PSK);
            var y = new Raw(f, PSK);
            var z = new Raw(f, PSK);
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 1, 0, NONE));
            assertEquals(0, y.flags(Exchange.KIND_UP, 0, 1, 0, NONE));
            assertEquals(2, f.endpoint.exchange.live());
            assertEquals(503, z.send(Exchange.KIND_UP, 0, 1, 0, NONE, false).status, "beyond the source's share");
            assertEquals(503, x.send(Exchange.KIND_DOWN, 0, 0, 0, NONE, false).status, "the new carriers hold the share");
            assertEquals(2, f.endpoint.exchange.live());
            // The carrier sends no first record: the listener closes it, and its slot goes. A reply can
            // precede the arming of that deadline, so time passes until it has been armed and reached.
            waitFor(() -> {
                clock.advance(Duration.ofSeconds(1));
                try { return z.send(Exchange.KIND_UP, 0, 1, 0, NONE, false).status == 200; } catch (Exception e) { throw new RuntimeException(e); }
            }, "the second carrier served");
        }
    }

    /** HTTP/1.1 requests pipelined in one write are answered in their order, though the first is held. */
    @Test void pipelinedRequestsAreAnsweredInOrder() throws Exception {
        var c = cfg().holdTime(Duration.ofMillis(400)).build();
        try (var f = Fixture.plain(b -> b.exchange(c))) {
            var x = new Raw(f, PSK);
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 1, 0, NONE));
            byte[] nonce = new byte[Exchange.NONCE];
            RANDOM.nextBytes(nonce);
            byte[] down = request(PSK, x.cid, Exchange.KIND_DOWN, 0, 0, 0, RAW_TIME, nonce, NONE);
            byte[] junk = new byte[Exchange.HDR]; // not authenticated: the host answers it at once
            java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
            for (byte[] b : new byte[][] {down, junk}) {
                out.writeBytes(("POST " + f.base.getRawPath() + " HTTP/1.1\r\nHost: " + f.base.getHost() + "\r\nContent-Length: " + b.length
                        + "\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1));
                out.writeBytes(b);
            }
            try (Socket s = new Socket(f.base.getHost(), f.base.getPort())) {
                s.setSoTimeout(10_000);
                s.getOutputStream().write(out.toByteArray());
                s.getOutputStream().flush();
                InputStream in = new BufferedInputStream(s.getInputStream());
                TestProxy.Head first = TestProxy.head(in);
                TestProxy.body(in, first, false, 0);
                assertEquals(200, first.status(), "the held DOWN answers first");
                assertNotEquals(200, TestProxy.head(in).status());
            }
        }
    }

    @Test void withdrawingAnExchangeHeadWaitsForTheActualRequestWrite() throws Exception {
        // HS-16, HS-16a.
        for (boolean before : new boolean[]{true, false}) {
            var intercepted = new CompletableFuture<io.netty.channel.ChannelPromise>();
            var channel = new io.netty.channel.embedded.EmbeddedChannel(new io.netty.channel.ChannelOutboundHandlerAdapter() {
                @Override public void write(io.netty.channel.ChannelHandlerContext context, Object msg, io.netty.channel.ChannelPromise promise) {
                    io.netty.util.ReferenceCountUtil.release(msg);
                    intercepted.complete(promise);
                }
            }, new io.netty.channel.ChannelInboundHandlerAdapter());
            try {
                var ctx = channel.pipeline().lastContext();
                var head = new ResponseHead(_ -> {}, ctx::close);
                var opened = head.open();
                var release = new io.zmux.internal.spi.AttachmentRelease();
                if (before) opened.cancel(false);
                var response = new io.netty.handler.codec.http.DefaultFullHttpResponse(io.netty.handler.codec.http.HttpVersion.HTTP_1_1,
                        io.netty.handler.codec.http.HttpResponseStatus.OK, io.netty.buffer.Unpooled.buffer().writeByte(1));
                ExchangeServer.writeResponse(ctx, response, head, release,
                        () -> fail("withdrawn request resumed"));
                if (before) assertFalse(intercepted.isDone());
                else {
                    var actual = intercepted.get(3, TimeUnit.SECONDS);
                    assertFalse(release.completion().isDone());
                    opened.cancel(false);
                    channel.runPendingTasks();
                    assertFalse(head.released().toCompletableFuture().isDone());
                    actual.setFailure(new java.nio.channels.ClosedChannelException());
                }
                release.completion().get(3, TimeUnit.SECONDS);
                assertEquals(0, response.refCnt());
                assertFalse(channel.isActive());
            } finally { channel.finishAndReleaseAll(); }
        }
    }

    @Test void terminatedRequestLoopSettlesTheTakeoverHeadAndReleasesTheFinalWrite() throws Exception {
        // HS-16.
        var context = new CompletableFuture<io.netty.channel.ChannelHandlerContext>();
        var carrierGroup = new io.netty.channel.MultiThreadIoEventLoopGroup(1, io.netty.channel.nio.NioIoHandler.newFactory());
        try (var f = Fixture.plain(b -> b.exchange(cfg().build()))) {
            try {
                new io.netty.bootstrap.Bootstrap().group(carrierGroup).channel(io.netty.channel.socket.nio.NioSocketChannel.class)
                        .handler(new io.netty.channel.ChannelInboundHandlerAdapter() {
                            @Override public void channelActive(io.netty.channel.ChannelHandlerContext ctx) { context.complete(ctx); }
                        }).connect(f.server.localAddress()).sync();
                var ctx = context.get(3, TimeUnit.SECONDS);
                carrierGroup.shutdownGracefully(0, 0, TimeUnit.SECONDS).sync();
                var head = new ResponseHead(_ -> {}, ctx::close);
                var opened = head.open();
                var attachment = new io.zmux.internal.spi.AttachmentRelease();
                var last = attachment.fork();
                attachment.close();
                var response = new io.netty.handler.codec.http.DefaultFullHttpResponse(
                        io.netty.handler.codec.http.HttpVersion.HTTP_1_1, io.netty.handler.codec.http.HttpResponseStatus.OK,
                        io.netty.buffer.Unpooled.buffer().writeByte(1));
                ExchangeServer.writeResponse(ctx, response, head, last, () -> fail("terminated request resumed"));
                var error = assertThrows(java.util.concurrent.ExecutionException.class, () -> opened.get(3, TimeUnit.SECONDS));
                assertInstanceOf(java.nio.channels.ClosedChannelException.class, error.getCause());
                attachment.completion().get(3, TimeUnit.SECONDS);
                assertEquals(0, response.refCnt());
            } finally { carrierGroup.shutdownGracefully(0, 0, TimeUnit.SECONDS).sync(); }
        }
    }

    /** Closing the endpoint after a carrier's event loop shut down neither throws nor skips the other carriers. */
    @Test void closeAfterTheCarriersLoopShutDown() throws Exception {
        var c = cfg().holdTime(Duration.ofSeconds(1)).build();
        var f = Fixture.plain(b -> b.exchange(c));
        try {
            var x = new Raw(f, PSK);
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 1, 0, NONE));
            assertEquals(1, f.endpoint.exchange.live());
            f.group.shutdownGracefully(0, 0, java.util.concurrent.TimeUnit.MILLISECONDS).syncUninterruptibly();
            assertDoesNotThrow(f.endpoint::close);
            assertEquals(0, f.endpoint.exchange.live(), "the carrier of a gone loop is dropped");
        } finally {
            // The fixture's own close needs the group this test shut down.
            f.listener.close();
            f.loops.close();
        }
    }

    /** A carrier the listener rejects ends its downlink; the final CLOSE completes it. */
    @Test void completionAndClose() throws Exception {
        var c = ExchangeConfig.builder(new byte[32]).holdTime(Duration.ofSeconds(1)).build();
        try (var f = Fixture.plain(b -> b.exchange(c))) {
            var x = new Raw(f, NONE);
            assertEquals(0, x.flags(Exchange.KIND_UP, Exchange.FLAG_FIN, 0, 0, new byte[] {(byte) 0xff}));
            int down = x.flags(Exchange.KIND_DOWN, 0, 0, 0, NONE);
            assertTrue(down == Exchange.FLAG_FIN || down == Exchange.FLAG_GONE, "flags " + down);
            if (down == Exchange.FLAG_FIN) assertEquals(0, x.flags(Exchange.KIND_CLOSE, 0, 0, 1, NONE));
            waitFor(() -> f.endpoint.exchange.live() == 0, "the carrier ends");
            assertEquals(Exchange.FLAG_GONE, x.flags(Exchange.KIND_DOWN, 0, 1, 1, NONE));
        }
    }

    @Test void closedListenerRefusesNewCarriers() throws Exception {
        var c = cfg().holdTime(Duration.ofSeconds(1)).build();
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().firstRecordTimeout(Duration.ofSeconds(10)).build()), b -> b.exchange(c), false, null)) {
            // A request that arrived before the listener closed, authenticated after: BUSY, nothing created.
            byte[] early = fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[] {1});
            try (var pending = new PartialPost(f, early, 10, null)) {
                f.listener.close();
                Resp response = pending.finish(early, 10);
                assertEquals(200, response.status);
                assertEquals(Exchange.FLAG_BUSY, response.flags());
            }
            assertEquals(0, f.endpoint.exchange.live(), "no carrier stays");
            var x = new Raw(f, PSK);
            // A request to a closed listener is still authenticated, and answered GONE.
            assertEquals(Exchange.FLAG_GONE, x.flags(Exchange.KIND_UP, 0, 0, 0, new byte[] {1}));
            assertEquals(0, f.endpoint.exchange.live(), "no carrier stays");
            // One that is not authenticated is the host's.
            assertEquals(404, x.send(Exchange.KIND_UP, 0, 0, 0, NONE, true).status);
        }
    }

    /** An unknown Kind: Data limited to 0, then a malformed request that fails the carrier with GONE. */
    @Test void unknownKindFailsTheCarrier() throws Exception {
        var c = cfg().holdTime(Duration.ofMillis(50)).build();
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().firstRecordTimeout(Duration.ofSeconds(10)).build()), b -> b.exchange(c), false, null)) {
            var x = new Raw(f, PSK);
            assertEquals(0, x.flags(Exchange.KIND_UP, 0, 1, 0, NONE));
            assertEquals(1, f.endpoint.exchange.live());
            assertEquals(404, x.send(7, 0, 0, 0, new byte[] {1}, false).status, "Data above the limit 0: not authenticated");
            assertEquals(1, f.endpoint.exchange.live(), "and nothing changed");
            assertEquals(Exchange.FLAG_GONE, x.flags(7, 0, 0, 0, NONE));
            waitFor(() -> f.endpoint.exchange.live() == 0, "the carrier fails");
            assertEquals(Exchange.FLAG_GONE, x.flags(Exchange.KIND_UP, 0, 2, 0, NONE));
            assertEquals(Exchange.FLAG_GONE, new Raw(f, PSK).flags(7, 0, 0, 0, NONE), "and creates none");
        }
    }

    /**
     * A request after a new carrier's first takes a slot of the same source while the carrier
     * still holds its own until it enters a session, so the default share must leave room for it.
     */
    @Test void theDefaultSourceShareLeavesRoomForACarriersNextRequest() {
        assertTrue(io.zmux.ListenerConfig.builder().build().limits().maxPendingPerSource() >= 2);
    }

    /** An authenticated request whose body ends early: 400, no body, nothing created. */
    @Test void aTruncatedBodyIs400() throws Exception {
        var c = cfg().holdTime(Duration.ofMillis(50)).build();
        try (var f = new Fixture(b -> b, b -> b.limits(io.zmux.ListenerLimits.builder().firstRecordTimeout(Duration.ofSeconds(10)).build()), b -> b.exchange(c), false, null)) {
            var ch = new io.netty.channel.embedded.EmbeddedChannel();
            ch.attr(HttpEndpoint.SOURCE).set(new java.net.InetSocketAddress("192.0.2.1", 1));
            ch.pipeline().addLast(new Router(f.endpoint));
            byte[] q = fresh(f, newCid(), Exchange.KIND_UP, 0, new byte[20]);
            var req = new io.netty.handler.codec.http.DefaultHttpRequest(io.netty.handler.codec.http.HttpVersion.HTTP_1_1,
                    io.netty.handler.codec.http.HttpMethod.POST, f.base.getRawPath());
            io.netty.handler.codec.http.HttpUtil.setContentLength(req, q.length);
            ch.writeInbound(req);
            ch.writeInbound(new io.netty.handler.codec.http.DefaultLastHttpContent(
                    io.netty.buffer.Unpooled.wrappedBuffer(Arrays.copyOf(q, q.length - 5))));
            ch.runPendingTasks();
            io.netty.handler.codec.http.FullHttpResponse resp = ch.readOutbound();
            assertNotNull(resp);
            assertEquals(400, resp.status().code());
            assertEquals(0, resp.content().readableBytes());
            resp.release();
            assertEquals(0, f.endpoint.exchange.live());
            ch.finishAndReleaseAll();
        }
    }

    /** Lost, repeated, delayed and replayed requests and responses through a proxy. */
    @Test void faults() throws Exception {
        var c = cfg().holdTime(Duration.ofMillis(500)).backoff(io.zmux.Backoff.defaults().withRange(Duration.ofMillis(5), Duration.ofMillis(100)).withJitter(0.5))
                .requestTimeout(Duration.ofSeconds(3)).upPieceSize(64 << 10).downPieceSize(64 << 10).build();
        try (var f = Fixture.plain(b -> b.exchange(c));
             var px = new TestProxy(f.base, TestProxy.Profile.bufferingCdn(), new TestProxy.Faults(0.05, 0.05, 0.1, 0.2, 30, 0.05, null), 7);
             var hc = f.client(b -> b)) {
            try (var s = Zmux.start(hc.dial(px.base.toString(), c), Role.CLIENT, f.config)) {
                echo(f, s, 1 << 20);
            }
        }
    }

    /** BUSY makes the client repeat; GONE fails the carrier. */
    @Test void busyAndGone() throws Exception {
        var c = ExchangeConfig.builder(new byte[32]).holdTime(Duration.ofMillis(500))
                .backoff(io.zmux.Backoff.defaults().withRange(Duration.ofMillis(5), Duration.ofMillis(50)).withJitter(0.5)).build();
        AtomicInteger busy = new AtomicInteger();
        try (var f = Fixture.plain(b -> b.exchange(c));
             var px = new TestProxy(f.base, TestProxy.Profile.bufferingCdn(),
                     new TestProxy.Faults(0, 0, 0, 0, 0, 0, body -> busy.getAndIncrement() % 3 == 0 ? answer(body, Exchange.FLAG_BUSY) : null), 1);
             var hc = f.client(b -> b)) {
            try (var s = Zmux.start(hc.dial(px.base.toString(), c), Role.CLIENT, f.config)) {
                echo(f, s, 256 << 10);
            }
            assertTrue(busy.get() > 3);
        }
        try (var f = Fixture.plain(b -> b.exchange(c));
             var px = new TestProxy(f.base, TestProxy.Profile.bufferingCdn(),
                     new TestProxy.Faults(0, 0, 0, 0, 0, 0, body -> answer(body, Exchange.FLAG_GONE)), 1);
             var hc = f.client(b -> b)) {
            Throwable e = readFailure(hc.dial(px.base.toString(), c));
            assertEquals(ExchangeClient.GONE, e.getMessage());
        }
    }

    /**
     * A repeat falls due after the one the client's timer fired for: the timer is armed for it again. Here the
     * first DOWN is answered BUSY, then the UP with the first record, so the UP's repeat is due after the DOWN's;
     * the DOWN's repeat is then held by the server, and nothing but the timer is left to send the first record
     * before the listener's first-record timeout.
     */
    @Test void aRepeatDueAfterTheTimerThatFiredIsStillSent() throws Exception {
        var c = ExchangeConfig.builder(new byte[32]).backoff(io.zmux.Backoff.defaults().withRange(Duration.ofMillis(300), Duration.ofMillis(300)).withJitter(0)).build();
        var downBusy = new java.util.concurrent.CountDownLatch(1);
        var down = new java.util.concurrent.atomic.AtomicBoolean();
        var up = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.function.UnaryOperator<byte[]> respond = body -> {
            if (body.length < Exchange.HDR) return null;
            var q = Exchange.parseHeader(ByteBuffer.wrap(body));
            if (q.kind() == Exchange.KIND_DOWN && q.seq() == 0 && down.compareAndSet(false, true)) {
                downBusy.countDown();
                return answer(body, Exchange.FLAG_BUSY);
            }
            if (q.kind() == Exchange.KIND_UP && up.compareAndSet(false, true)) {
                try {
                    if (!downBusy.await(10, TimeUnit.SECONDS)) return null;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
                return answer(body, Exchange.FLAG_BUSY);
            }
            return null;
        };
        try (var f = Fixture.plain(b -> b.exchange(c));
             var px = new TestProxy(f.base, TestProxy.Profile.bufferingCdn(), new TestProxy.Faults(0, 0, 0, 0, 0, 0, respond), 1);
             var hc = f.client(b -> b);
             var s = Zmux.start(hc.dial(px.base.toString(), c), Role.CLIENT, f.config)) {
            echo(f, s, 1 << 10);
        }
        assertTrue(up.get(), "the UP was answered BUSY");
    }

    /** A response to body with flags, computed without a PSK. */
    static byte[] answer(byte[] body, int flags) {
        if (body.length < Exchange.HDR) return null;
        var q = Exchange.parseHeader(ByteBuffer.wrap(body));
        if (q.kind() == Exchange.KIND_CLOSE) return null;
        var key = Exchange.key(NONE, q.cid());
        ByteBuffer h = Exchange.responseHeader(key, q, flags, ByteBuffer.allocate(0));
        byte[] out = new byte[h.remaining()];
        h.get(out);
        return out;
    }

    /** Starts p's downlink and waits for its failure (null: none within 10 s). */
    static Throwable readFailure(PipeIo p) throws Exception {
        CompletableFuture<Throwable> err = new CompletableFuture<>();
        p.reader().start(new PipeReader.Sink() {
            @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) { Runnable release = () -> { chunk.close(); consumed.run(); }; release.run(); }
            @Override public void onEnd() { err.complete(null); }
            @Override public void onError(Throwable cause) { err.complete(cause); }
        });
        try {
            return err.get(10, TimeUnit.SECONDS);
        } finally {
            p.reader().close();
            p.writer().close();
        }
    }

    /** An UP over the server's limit is not authenticated, and the carrier fails at its deadline; a DOWN over the client's fails it at once. */
    @Test void bodyLimits() throws Exception {
        var srv = ExchangeConfig.builder(new byte[32]).upPieceSize(16 << 10).holdTime(Duration.ofMillis(100)).build();
        try (var f = Fixture.plain(b -> b.exchange(srv)); var hc = f.client(b -> b)) {
            var cl = ExchangeConfig.builder(new byte[32]).upPieceSize(2 << 20).coalesce(Duration.ZERO)
                    .deadline(Duration.ofSeconds(1)).build();
            PipeIo p = hc.dial(f.base.toString(), cl);
            CompletableFuture<Throwable> wrote = new CompletableFuture<>();
            p.writer().write(io.zmux.carrier.OutboundBatch.of(ByteBuffer.allocate(2 << 20)), new io.zmux.carrier.PipeWriter.Completion() {
                @Override public void completed() { wrote.complete(null); }
                @Override public void failed(Throwable cause) { wrote.complete(cause); }
            });
            assertEquals(ExchangeClient.DEADLINE, readFailure(p).getMessage());
        }
        try (var f = Fixture.plain(b -> b.exchange(srv));
             var px = new TestProxy(f.base, TestProxy.Profile.bufferingCdn(), new TestProxy.Faults(0, 0, 0, 0, 0, 0, body -> new byte[2 << 20]), 1);
             var hc = f.client(b -> b)) {
            var cl = ExchangeConfig.builder(new byte[32]).downPieceSize(16 << 10).build();
            assertEquals(ExchangeClient.PROTOCOL, readFailure(hc.dial(px.base.toString(), cl)).getMessage());
        }
    }

    /** UP and DOWN requests to different fronts and paths reach one server. */
    @Test void splitTargets() throws Exception {
        var c0 = ExchangeConfig.builder(new byte[32]).holdTime(Duration.ofSeconds(1)).build();
        try (var f = Fixture.plain(b -> b.exchange(c0));
             var up = new TestProxy(f.base, TestProxy.Profile.PASS); var down = new TestProxy(f.base, TestProxy.Profile.PASS);
             var hc = f.client(b -> b)) {
            var c = ExchangeConfig.builder(new byte[32]).downUrl(down.base + "/down/{instance}/{nonce}").build();
            try (var s = Zmux.start(hc.dial(up.base + "/up/{instance}", c), Role.CLIENT, f.config)) {
                echo(f, s, 1 << 20);
            }
            assertTrue(up.requests.get() > 0 && down.requests.get() > 0, up.requests + " " + down.requests);
        }
    }

    /** The default piece size keeps every body, after the encoding, at most 1,000,000 bytes. */
    @Test void defaultBodySize() throws Exception {
        for (boolean b64 : new boolean[] {false, true}) {
            int piece = ExchangeConfig.defaultPieceSize(b64);
            java.util.function.IntToLongFunction body = n -> b64 ? Exchange.base64Length(Exchange.REQ_OVERHEAD + n) : Exchange.REQ_OVERHEAD + n;
            assertTrue(body.applyAsLong(piece) <= 1_000_000 && body.applyAsLong(piece + 3) > 1_000_000, "piece " + piece);
            var c = cfg().base64(b64).holdTime(Duration.ofSeconds(2)).coalesce(Duration.ofMillis(200)).build();
            assertEquals(piece, c.upPieceSize());
            assertEquals(piece, c.downPieceSize());
            assertEquals(1 << 20, c.upLimit());
            try (var f = Fixture.plain(b -> b.exchange(c)); var px = new TestProxy(f.base, TestProxy.Profile.bufferingCdn());
                 var hc = f.client(b -> b)) {
                try (var s = Zmux.start(hc.dial(px.base.toString(), c), Role.CLIENT, f.config)) {
                    echo(f, s, 3 << 20);
                }
                long req = px.maxRequestBody.get(), resp = px.maxResponseBody.get();
                assertTrue(req > 0 && req <= 1_000_000 && resp > 0 && resp <= 1_000_000, "largest bodies " + req + " " + resp);
            }
        }
    }

    @Test void configNeedsAPsk() {
        assertThrows(IllegalArgumentException.class, () -> ExchangeConfig.builder(new byte[0]));
        try (var hc = HttpCarrierClient.builder().build()) {
            assertThrows(IllegalArgumentException.class, () -> hc.dial("ftp://x/{nonce}", cfg().build()));
        } catch (IOException e) {
            fail(e);
        }
    }

    /** Both halves can close while the server is returning unusable replies. */
    @Test void aClosedCarrierEndsWhileItsServerIsGone() throws Exception {
        var uploadArrived = new CompletableFuture<Void>();
        var badReplies = new TestProxy.Faults(0, 0, 0, 0, 0, 0, body -> {
            // DOWN polling starts immediately. Only an UP request proves a write is in flight.
            if (body[Exchange.CID] == Exchange.KIND_UP) uploadArrived.complete(null);
            return new byte[3];
        });
        try (var f = Fixture.plain(b -> b.exchange(cfg().build()));
             var px = new TestProxy(f.base, TestProxy.Profile.bufferingCdn(), badReplies, 1);
             var hc = f.client(b -> b)) {
            // Graceful close can wait for the current attempt. Keep its timeout below
            // the 20 s guard, and the carrier's 30 s retry deadline above the guard.
            var cl = cfg().requestTimeout(Duration.ofSeconds(3))
                    .backoff(io.zmux.Backoff.defaults().withRange(Duration.ofMillis(20), Duration.ofMillis(100)).withJitter(0.5)).build();
            PipeIo p = hc.dial(px.base.toString(), cl);
            p.writer().write(io.zmux.carrier.OutboundBatch.of(ByteBuffer.wrap(new byte[] {'x'})), new io.zmux.carrier.PipeWriter.Completion() {
                @Override public void completed() { }
                @Override public void failed(Throwable cause) { }
            });
            uploadArrived.get(20, TimeUnit.SECONDS);
            assertFalse(hc.exchanges.isEmpty());
            p.writer().close();
            p.reader().close();
            waitFor(hc.exchanges::isEmpty, "closed exchange carrier still registered");
        }
    }

    static void waitFor(java.util.function.BooleanSupplier ok, String what) throws InterruptedException {
        io.zmux.nettytest.Eventually.await(Duration.ofSeconds(20), what, ok::getAsBoolean);
    }
}
