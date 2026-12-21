package io.zmux;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Sessions over real TCP and TLS carriers, with leak checks after each. */
@Timeout(120)
class NetworkTest {
    static InetSocketAddress any() throws Exception {
        return new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);
    }

    interface Dial {
        ZmuxSession dial(InetSocketAddress addr, ZmuxConfig cfg) throws Exception;
    }

    void exchange(ZmuxListener l, ZmuxConfig cfg, Dial dial, int streams, int size) throws Exception {
        try (var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<ZmuxSession> sf = ex.submit((java.util.concurrent.Callable<ZmuxSession>) l::accept);
            ZmuxSession c = dial.dial(l.localAddress(), cfg);
            ZmuxSession s = sf.get();
            List<Future<?>> fs = new ArrayList<>();
            fs.add(ex.submit(() -> {
                for (int i = 0; i < streams; i++) {
                    ZmuxStream st = s.acceptBi();
                    fs.add(ex.submit(() -> {
                        byte[] got = SessionTest.readAll(st);
                        st.write(MessageDigest.getInstance("SHA-256").digest(got));
                        st.finish();
                        st.close();
                        return null;
                    }));
                }
                return null;
            }));
            List<Future<?>> cs = new ArrayList<>();
            for (int i = 0; i < streams; i++) {
                int seed = i;
                cs.add(ex.submit(() -> {
                    byte[] data = new byte[size];
                    new Random(seed).nextBytes(data);
                    ZmuxStream st = c.openBi(Preamble.EMPTY);
                    st.write(data);
                    st.finish();
                    assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(data), SessionTest.readAll(st));
                    st.close();
                    return null;
                }));
            }
            for (Future<?> f : cs) f.get();
            fs.getFirst().get();
            c.abort(0, "done");
            assertInstanceOf(SessionError.ApplicationClosed.class, s.awaitClosed());
            c.awaitClosed();
        }
    }

    @Test void failedEngineFactoryClosesOnlyItsArrival() throws Exception {
        // HS-08.
        var context = javax.net.ssl.SSLContext.getInstance("TLSv1.3");
        try (var loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().maxPendingPerSource(2).build())
                    .tls(TlsOptions.server(context)).build()).serve(any())) {
                try (var socket = new java.net.Socket()) {
                    socket.connect(listener.localAddress(), 5000);
                    socket.setSoTimeout(5000);
                    assertEquals(-1, socket.getInputStream().read());
                }
                TestTls.initializeServer(context);
                try (var client = Zmux.start(Zmux.dialTls(listener.localAddress(), TlsOptions.client(TestTls.client(), "localhost"), DialOptions.from(cfg)), Role.CLIENT, cfg);
                     var server = listener.accept(java.time.Duration.ofSeconds(5))) {
                    org.junit.jupiter.api.Assertions.assertNotNull(server);
                    assertEquals(1, client.pipes().size());
                }
            }
        }
    }

    @Test
    void tcp() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.of(cfg)).serve(any())) {
                exchange(l, cfg, (addr, config) -> Zmux.start(Zmux.dial(addr, DialOptions.from(config)), Role.CLIENT, config), 16, 4 << 20);
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }

    @Test
    void tls() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.builder().session(cfg).tls(TlsOptions.server(TestTls.server())).build()).serve(any())) {
                exchange(l, cfg, (a, c) -> {
                    ZmuxSession s = Zmux.start(Zmux.dialTls(a, TlsOptions.client(TestTls.client(), "localhost"), DialOptions.from(c)), Role.CLIENT, c);
                    assertEquals("qmux-02", s.info().applicationProtocol());
                    return s;
                }, 8, 2 << 20);
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }

    /**
     * A record the TLS layer rejects, read together with the peer's CONNECTION_CLOSE, does not hide
     * it: the records unwrapped before the bad one reach the session first.
     */
    @Test
    void tlsCloseFollowedByABadRecordIsStillApplicationClosed() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.builder().session(cfg).tls(TlsOptions.server(TestTls.server())).build()).serve(any());
                 var relay = java.nio.channels.ServerSocketChannel.open().bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))) {
                var spoil = new java.util.concurrent.atomic.AtomicBoolean();
                Thread.ofPlatform().daemon().start(() -> {
                    try (var in = relay.accept(); var out = java.nio.channels.SocketChannel.open(l.localAddress())) {
                        Thread.ofPlatform().daemon().start(() -> copy(out, in));
                        java.nio.ByteBuffer b = java.nio.ByteBuffer.allocate(1 << 17);
                        while (in.read(b) >= 0) {
                            if (spoil.get()) {
                                // The CONNECTION_CLOSE's record, then one whose MAC cannot verify, in one write.
                                b.put(new byte[] {0x17, 0x03, 0x03, 0x00, 0x20}).put(new byte[32]);
                                b.flip();
                                while (b.hasRemaining()) out.write(b);
                                return;
                            }
                            b.flip();
                            while (b.hasRemaining()) out.write(b);
                            b.clear();
                        }
                    } catch (Exception ended) { /* The test is over. */ }
                });
                ZmuxSession c = Zmux.start(Zmux.dialTls((InetSocketAddress) relay.getLocalAddress(), TlsOptions.client(TestTls.client(), "localhost"), DialOptions.from(cfg)), Role.CLIENT, cfg);
                try (ZmuxSession s = l.accept(java.time.Duration.ofSeconds(10))) {
                    c.openBi(Preamble.EMPTY).write(new byte[] {1});
                    s.acceptBi().close();
                    Thread.sleep(100); // Nothing else is in flight.
                    spoil.set(true);
                    c.abort(7, "bye");
                    var why = s.closed().get(5, java.util.concurrent.TimeUnit.SECONDS);
                    var app = assertInstanceOf(SessionError.ApplicationClosed.class, why, String.valueOf(why));
                    assertEquals(7, app.code());
                }
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }

    private static void copy(java.nio.channels.SocketChannel from, java.nio.channels.SocketChannel to) {
        java.nio.ByteBuffer b = java.nio.ByteBuffer.allocate(1 << 16);
        try {
            while (from.read(b) >= 0) { b.flip(); while (b.hasRemaining()) to.write(b); b.clear(); }
        } catch (java.io.IOException ended) { /* Either side closed. */ }
    }

    @Test
    void tlsWithoutCommonAlpnFails() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig server = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).protocols(List.of("other-02")).build()).build();
            ZmuxConfig client = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.builder().session(server).tls(TlsOptions.server(TestTls.server())).build()).serve(any())) {
                assertThrows(Exception.class, () -> Zmux.start(Zmux.dialTls(l.localAddress(), TlsOptions.client(TestTls.client(), "localhost"), DialOptions.from(client)), Role.CLIENT, client));
            }
        }
    }

    @Test
    void peerProcessExitIsPipesLost() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.of(cfg)).serve(any());
                 var ex = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<ZmuxSession> sf = ex.submit((java.util.concurrent.Callable<ZmuxSession>) l::accept);
                ZmuxSession c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg);
                ZmuxSession s = sf.get();
                ZmuxStream st = c.openBi(Preamble.EMPTY);
                st.write(new byte[10]);
                ZmuxStream peer = s.acceptBi();
                // Abrupt end of the server's carrier, as when its process exits.
                s.driver.post(() -> s.core.forceClose(new RuntimeException("test")));
                SessionError e = c.awaitClosed();
                assertTrue(e instanceof SessionError.TransportClosed || e instanceof SessionError.PipesLost, e.toString());
                peer.close();
                // The server's end is its own: it lingers for the client's close and still holds what its streams received.
                s.awaitClosed();
            }
            Leaks.none(loops);
        }
    }
    /**
     * An abort returns before the session's end: while it lingers for a silent peer, its stream
     * buffers still hold a read buffer, released only by the end that {@link ZmuxSession#closed()}
     * reports. A leak check must wait for that end.
     */
    @Test
    void anAbortedSessionReleasesItsReadBuffersAtItsEnd() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg)).serve(any()); var relay = new TcpRelay(listener.localAddress());
                 var client = Zmux.start(Zmux.dial(relay.address(), DialOptions.DEFAULT), Role.CLIENT, cfg); var server = listener.accept(java.time.Duration.ofSeconds(5))) {
                var out = client.openBi(Preamble.EMPTY);
                out.write(new byte[64 << 10]);
                var in = server.acceptBi();
                // Pushed to the stream's lane without copying: the rest of the piece references a read buffer.
                try (Chunk first = in.readChunk(1)) { assertEquals(1, first.remaining()); }
                assertTrue(loops.outstandingBuffers() > 0, "the queued rest holds no read buffer");
                relay.blackhole = true;
                // The abort ends the session asynchronously; its end releases what the lane held.
                server.abort(1, "gone");
                server.awaitClosed();
                Leaks.none(loops, () -> io.zmux.internal.diag.Diagnostics.outstandingTrace(loops));
                client.abort(0, "done");
            }
        }
    }
}

