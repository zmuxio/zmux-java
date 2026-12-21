package io.zmux.http;

import static org.junit.jupiter.api.Assertions.*;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.ContinuationWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;

import io.zmux.HttpStatusException;
import io.zmux.PrefixAuth;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.carrier.Framing;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class WebSocketTest {
    static URI ws(URI base) { return URI.create(base.toString().replaceFirst("^http", "ws")); }

    @Test void echoOverWsAndWss() throws Exception {
        for (boolean tls : new boolean[] {false, true}) {
            try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket(), tls, null); var c = f.client(b -> b)) {
                PipeIo p = c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of()));
                assertEquals(Framing.MESSAGES, p.framing());
                assertEquals("qmux-02", p.capabilities().applicationProtocol());
                try (var s = Zmux.start(p, Role.CLIENT, f.config)) {
                    f.echo(s);
                }
            }
        }
    }

    @Test void subprotocolsByTheServersPreferenceWithAliases() {
        var accepted = List.of("b-02", "qmux-02.app", "a-02", "plain");
        assertEquals("b-02", WebSocketServer.select(accepted, List.of("a-02", "b-02")));
        assertEquals("b-01", WebSocketServer.select(accepted, List.of("a-02", "b-01")));
        assertEquals("qmux-01.app", WebSocketServer.select(accepted, List.of("a-01", "qmux-01.app")));
        assertEquals("a-02", WebSocketServer.select(accepted, List.of("a-02", "qmux-00.app")));
        assertEquals("plain", WebSocketServer.select(accepted, List.of("plain")));
        assertNull(WebSocketServer.select(accepted, List.of("plain-01", "B-02", "qmux-01")));
        assertNull(WebSocketServer.select(List.of("qmux-02"), List.of("qmux-00", "qmux-01.x", "qmux")));
    }

    @Test void theSelectedSubprotocolIsThePipesProtocol() throws Exception {
        try (var f = new Fixture(b -> b.runtime(io.zmux.RuntimeConfig.builder().protocols(List.of("b-02", "a-02")).build()), b -> b, b -> b.webSocket(), false, null); var c = f.client(b -> b)) {
            PipeIo p = c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of("a-02", "b-02")));
            assertEquals("b-02", p.capabilities().applicationProtocol());
            try (var s = Zmux.start(p, Role.CLIENT, f.config)) { f.echo(s); }
            // Only an alias offered: the server selects it, and the session runs.
            p = c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of("b-01")));
            assertEquals("b-01", p.capabilities().applicationProtocol());
            try (var s = Zmux.start(p, Role.CLIENT, f.config)) { f.echo(s); }
        }
    }

    @Test void requestsTheServerDoesNotTakeGoToTheHostWithNothingWritten() throws Exception {
        var seen = new LinkedBlockingQueue<HostHandler.Seen>();
        try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket(), false, () -> new HostHandler(seen)); var c = f.client(b -> b)) {
            String key = "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n";
            // No accepted subprotocol.
            String got = RawHttp.send(f.base, "GET /z HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" + key
                    + "Sec-WebSocket-Protocol: other\r\n\r\n", null);
            assertTrue(got.startsWith("HTTP/1.1 200") && got.endsWith("host"), got);
            // Not a valid upgrade: no key.
            got = RawHttp.send(f.base, "GET /z HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                    + "Sec-WebSocket-Protocol: qmux-02\r\n\r\n", null);
            assertTrue(got.endsWith("host"), got);
            assertEquals(2, seen.size());
            var e = assertThrows(HttpStatusException.class, () -> c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of("zz-02"))));
            assertEquals(200, e.status());
        }
    }

    @Test void noSubprotocolAcceptsAndOffersNone() throws Exception {
        var seen = new LinkedBlockingQueue<HostHandler.Seen>();
        String upgrade = "GET /z HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n";
        try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket(HttpEndpoint.Builder.NO_SUBPROTOCOL), false, () -> new HostHandler(seen));
             var c = f.client(b -> b)) {
            PipeIo p = c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of(HttpEndpoint.Builder.NO_SUBPROTOCOL)));
            assertEquals("", p.capabilities().applicationProtocol());
            try (var s = Zmux.start(p, Role.CLIENT, f.config)) { f.echo(s); }
            // A request that offers subprotocols, none of them accepted, is the host's.
            assertTrue(RawHttp.send(f.base, upgrade + "Sec-WebSocket-Protocol: qmux-02\r\n\r\n", null).endsWith("host"));
            var e = assertThrows(HttpStatusException.class, () -> c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of())));
            assertEquals(200, e.status());
            // The marker cannot be offered next to other protocols.
            assertThrows(IllegalArgumentException.class,
                    () -> c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of(HttpEndpoint.Builder.NO_SUBPROTOCOL, "a-02"))));
        }
        // Without the marker a request with no subprotocol is the host's.
        try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket(), false, () -> new HostHandler(seen))) {
            assertTrue(RawHttp.send(f.base, upgrade + "\r\n", null).endsWith("host"));
        }
        // With it among others, both forms are accepted.
        try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket("qmux-02", HttpEndpoint.Builder.NO_SUBPROTOCOL), false, null); var c = f.client(b -> b)) {
            try (var s = Zmux.start(c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of())), Role.CLIENT, f.config)) { f.echo(s); }
            try (var s = Zmux.start(c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of(HttpEndpoint.Builder.NO_SUBPROTOCOL))), Role.CLIENT, f.config)) { f.echo(s); }
        }
    }

    @Test void admissionOnTheUpgradeHead() throws Exception {
        PrefixAuth auth = AdmissionHttpTest.AUTH;
        var verifier = AdmissionHttpTest.TICKET.verifier();
        var seen = new LinkedBlockingQueue<HostHandler.Seen>();
        try (var f = new Fixture(b -> b, l -> l.admission(verifier.admission().refusal(io.zmux.AdmissionVerdict.FALLBACK).build()),
                e -> e.webSocket(), true, () -> new HostHandler(seen)); var c = f.client(b -> b)) {
            try (var s = Zmux.start(c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of()).withCredential(auth)), Role.CLIENT, f.config)) {
                f.echo(s);
            }
            assertTrue(seen.isEmpty());
            // Without a credential, the upgrade request goes to the host, unanswered before.
            var e = assertThrows(HttpStatusException.class, () -> c.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of())));
            assertEquals(200, e.status());
            assertEquals("GET", seen.poll(2, TimeUnit.SECONDS).method());
        }
    }

    @Test void aShortAnonymousHelloAfterUpgradeEmitsNoInnerFlight() throws Exception {
        verifyShortAnonymousHelloAfterUpgrade();
    }

    /** The production websocket client only yields a carrier after reading status 101. */
    static void verifyShortAnonymousHelloAfterUpgrade() throws Exception {
        var gate = new io.zmux.seal.Gate() {
            @Override public io.zmux.seal.Resolution resolve(byte[] handle, java.net.SocketAddress source) { return null; }
            @Override public io.zmux.seal.Credential credential(byte[] handle, io.zmux.seal.Profile profile,
                                                                 byte[] keyId, java.net.SocketAddress source) { return null; }
            @Override public Object commit(io.zmux.seal.CommitRequest request, java.net.SocketAddress source) {
                throw new AssertionError("short Hello reached the commit point");
            }
        };
        byte[] scalar = new byte[32];
        scalar[0] = 7;
        try (var key = io.zmux.seal.StaticKey.fromScalar(scalar)) {
            var seal = io.zmux.seal.ServerConfig.builder(gate).staticKey(key)
                    .acceptedProfiles(io.zmux.seal.Profile.XXHFS_CHACHA)
                    .handshakeLimits(new io.zmux.seal.HandshakeLimits(2, 1)).build();
            try (var f = new Fixture(b -> b,
                    l -> l.admission(AdmissionHttpTest.TICKET.verifier().admission().build()).inboundTransform(io.zmux.seal.Seal.server(seal)),
                    e -> e.webSocket(), true, null);
                 var client = f.client(b -> b)) {
                var carrier = client.dial(ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of()).withCredential(AdmissionHttpTest.AUTH));
                var input = RequestTakeoverTest.reading(carrier.reader());
                try {
                    RequestTakeoverTest.write(carrier.writer(), "\004\000");
                    String result = input.poll(5, TimeUnit.SECONDS);
                    assertNotNull(result);
                    assertTrue(result.equals("end") || result.startsWith("error "), result);
                    assertEquals(0, f.listener.stats().sessions());
                } finally {
                    carrier.reader().close();
                    carrier.writer().close();
                }
            }
        }
    }

    /** The messages of a carrier: binary (fragments joined), close, ping, text. */
    @Test void messages() throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel();
        BodyCarrier c = new BodyCarrier(ch, Framing.MESSAGES, true, true, WebSocketFrames.OUT, () -> {}, x -> { ch.close(); return null; });
        WebSocketFrames frames = new WebSocketFrames(c);
        List<String> got = new ArrayList<>();
        Throwable[] err = new Throwable[1];
        boolean[] end = new boolean[1];
        c.reader().start(new PipeReader.Sink() {
            @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) { Runnable release = () -> { chunk.close(); consumed.run(); }; chunk.withBuffer(data -> got.add(StandardCharsets.US_ASCII.decode(data).toString())); release.run(); }
            @Override public void onEnd() { end[0] = true; }
            @Override public void onError(Throwable cause) { err[0] = cause; }
        });
        ch.runPendingTasks();
        frames.read(new BinaryWebSocketFrame(Unpooled.copiedBuffer("ab", StandardCharsets.US_ASCII)));
        frames.read(new BinaryWebSocketFrame(false, 0, Unpooled.copiedBuffer("cd", StandardCharsets.US_ASCII)));
        frames.read(new ContinuationWebSocketFrame(false, 0, Unpooled.copiedBuffer("ef", StandardCharsets.US_ASCII)));
        frames.read(new ContinuationWebSocketFrame(true, 0, Unpooled.copiedBuffer("g", StandardCharsets.US_ASCII)));
        frames.read(new PingWebSocketFrame(Unpooled.copiedBuffer("p", StandardCharsets.US_ASCII)));
        ch.runPendingTasks();
        assertEquals(List.of("ab", "cdefg"), got);
        PongWebSocketFrame pong = ch.readOutbound();
        assertEquals("p", pong.content().toString(StandardCharsets.US_ASCII));
        pong.release();
        frames.read(new CloseWebSocketFrame(1000, ""));
        ch.runPendingTasks();
        assertTrue(end[0]);
        assertNull(err[0]);

        EmbeddedChannel ch2 = new EmbeddedChannel();
        BodyCarrier c2 = new BodyCarrier(ch2, Framing.MESSAGES, true, true, WebSocketFrames.OUT, () -> {}, x -> null);
        WebSocketFrames f2 = new WebSocketFrames(c2);
        c2.reader().start(new PipeReader.Sink() {
            @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) { Runnable release = () -> { chunk.close(); consumed.run(); }; release.run(); }
            @Override public void onEnd() { }
            @Override public void onError(Throwable cause) { err[0] = cause; }
        });
        ch2.runPendingTasks();
        f2.read(new TextWebSocketFrame("hello"));
        ch2.runPendingTasks();
        assertInstanceOf(java.net.ProtocolException.class, err[0]);
        assertFalse(ch2.isOpen());
        ch.finishAndReleaseAll();
        ch2.finishAndReleaseAll();
    }
}
