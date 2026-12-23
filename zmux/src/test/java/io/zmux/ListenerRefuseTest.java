package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.InetSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A listener that refuses a new session by its policy, while draining or with its backlog full,
 * sends CONNECTION_REFUSED after its own parameters, as under memory pressure. TCP, not a
 * synchronous memory pipe: the refusal must reach a client still writing its first records.
 */
@Timeout(30)
class ListenerRefuseTest {
    private static final InetSocketAddress LOOPBACK = new InetSocketAddress("127.0.0.1", 0);

    @Test void aDrainingListenerRefusesANewSession() throws Exception {
        // HS-30, HS-32.
        try (var l = Zmux.listener(ListenerConfig.builder().backlog(1).build()).serve(LOOPBACK)) {
            l.drain("emptying");
            assertEquals("emptying", assertRefused(l).reason());
            l.undrain();
            try (var peer = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.defaults()); var accepted = l.accept()) {
                assertNotNull(accepted.observation().ping());
                assertNotNull(peer.observation().ping());
            }
            l.drain("new reason");
            l.drain("replacement");
            assertEquals("replacement", assertRefused(l).reason());
            assertEquals(2, l.stats().refused());
        }
    }

    @Test void classificationsInProgressKeepTheirDecisionAcrossDrainChanges() throws Exception {
        var owner = new java.util.concurrent.atomic.AtomicReference<ZmuxListener>();
        var cfg = ListenerConfig.builder().sessionConfig(request -> {
            owner.get().drain("later");
            return null;
        }).build();
        try (var listener = Zmux.listener(cfg).serve(LOOPBACK)) {
            owner.set(listener);
            try (var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.defaults()); var server = listener.accept()) {
                assertNotNull(server.observation().ping());
                assertNotNull(client.observation().ping());
            }
            assertEquals("later", assertRefused(listener).reason());
        }
    }

    @Test void shutdownDrainCannotBeUndone() throws Exception {
        // HS-34.
        try (var l = Zmux.listener(ListenerConfig.builder().build()).serve(LOOPBACK);
             var client = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.defaults()); var server = l.accept();
             var sending = client.openBi(Preamble.EMPTY)) {
            sending.write(new byte[]{1});
            try (var receiving = server.acceptBi()) {
                assertEquals(1, receiving.read(java.nio.ByteBuffer.allocate(1)));
                l.shutdownAsync(0, "shutdown reason");
                l.undrain();
                l.drain("ignored");
                assertEquals("shutdown reason", assertRefused(l).reason());
            }
        }
    }

    /** Expose only the server parameters. The client can try to join before seeing CONNECTION_CLOSE. */
    @Test void drainedBootstrapHasNoJoinRouteEvenWhileItsRefusalIsInFlight() throws Exception {
        // HS-33.
        var resume = new java.util.concurrent.CompletableFuture<Void>();
        long saved = io.zmux.internal.core.Session.closeLimit;
        io.zmux.internal.core.Session.closeLimit = java.util.concurrent.TimeUnit.SECONDS.toNanos(20); // the held write is not given up
        try (var loops = EventLoops.create(2)) {
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
                listener.drain("emptying");
                var pair = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
                var gated = new io.zmux.carrier.PipeWriter() {
                    boolean first = true;
                    @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
                        if (!first) { resume.thenRun(() -> pair[1].writer().write(batch, done)); return; }
                        first = false;
                        var bytes = java.nio.ByteBuffer.allocate(batch.bytes());
                        for (int i = 0; i < batch.segmentCount(); i++) bytes.put(batch.segment(i).duplicate());
                        bytes.flip();
                        int n = Math.toIntExact(io.zmux.internal.wire.VarInt.get(bytes, 0, bytes.limit()))
                                + io.zmux.internal.wire.VarInt.lengthOf(bytes.get(0));
                        pair[1].writer().write(io.zmux.carrier.OutboundBatch.of(bytes.slice(0, n)), new Completion() {
                            @Override public void completed() {
                                resume.thenRun(() -> {
                                    if (n == bytes.limit()) done.completed();
                                    else pair[1].writer().write(io.zmux.carrier.OutboundBatch.of(bytes.slice(n, bytes.limit() - n)), done);
                                });
                            }
                            @Override public void failed(Throwable t) { done.failed(t); }
                        });
                    }
                    @Override public void close() { pair[1].writer().close(); }
                };
                var bootstrap = listener.adapter().handle(io.zmux.carrier.PipeIo.of(pair[1].reader(), gated), JoinHint.inBand(null));
                try (var client = Zmux.start(pair[0], Role.CLIENT, cfg)) {
                    SessionTestSupport.await(loops, () -> listener.stats().refused() == 1);
                    var extra = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
                    var join = listener.adapter().handle(extra[1], JoinHint.inBand(null));
                    assertThrows(IOException.class, () -> client.addPipe(extra[0], PipeOptions.defaults()));
                    assertThrows(IOException.class, join::awaitSetup);
                    assertEquals(0, listener.stats().joins());
                    resume.complete(null);
                    assertThrows(IOException.class, bootstrap::awaitSetup);
                    var refusal = assertInstanceOf(SessionError.TransportClosed.class, client.awaitClosed());
                    assertTrue(refusal.isConnectionRefused());
                    assertEquals("emptying", refusal.reason());
                    // HS-32. Undrain accepts the next arrival; the original dialer's terminal result is immutable.
                    listener.undrain();
                    assertEquals(refusal, client.awaitClosed());
                    assertEquals(refusal, assertThrows(SessionClosedException.class, () -> client.openBi(Preamble.EMPTY)).error());
                } finally { resume.complete(null); }
            }
        } finally { io.zmux.internal.core.Session.closeLimit = saved; }
    }

    // A paired bootstrap reads the refusal code and reason over its downlink.
    @Test void pairedBootstrapReceivesTheDrainReasonInTheProtocol() throws Exception {
        // HS-30.
        try (var loops = EventLoops.create(2); var l = Zmux.listener(ListenerConfig.of(ListenerEntryTest.config(loops)))) {
            l.drain("split drain");
            for (boolean upFirst : new boolean[]{false, true}) {
                var up = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
                var down = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
                for (boolean upload : new boolean[]{upFirst, !upFirst}) {
                    var half = upload ? io.zmux.carrier.PipeIo.of(up[1].reader(), io.zmux.carrier.PipeIo.NO_WRITER)
                            : io.zmux.carrier.PipeIo.of(io.zmux.carrier.PipeIo.NO_READER, down[1].writer());
                    l.adapter().handle(half, JoinHint.pair(SplitBootstrapTest.token(upFirst ? 1 : 2), upload, null));
                }
                try (var c = Zmux.start(io.zmux.carrier.PipeIo.of(down[0].reader(), up[0].writer()), Role.CLIENT, l.config())) {
                    var refusal = assertInstanceOf(SessionError.TransportClosed.class, c.awaitClosed());
                    assertTrue(refusal.isConnectionRefused());
                    assertEquals("split drain", refusal.reason());
                } catch (ConnectionRefusedException refused) {
                    assertEquals("split drain", refused.reason());
                }
            }
            assertEquals(2, l.stats().refused());
            assertEquals(0, l.queued.get());
        }
    }

    @Test void defaultBacklog() {
        assertEquals(1024, ListenerConfig.defaults().backlog());
    }

    @Test void aFullBacklogRefusesANewSession() throws Exception {
        try (var l = Zmux.listener(ListenerConfig.builder().backlog(1).build()).serve(LOOPBACK);
             var unused = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.defaults())) {
            // The one backlog slot is taken by a session nobody accepts.
            SessionTestSupport.await(l.config().runtime().eventLoops(), () -> l.queued.get() == 1);
            var before = l.stats();
            assertRefused(l);
            var after = l.stats();
            assertEquals(1, before.sessions());
            assertEquals(1, after.sessions());
            assertEquals(before.refused() + 1, after.refused());
            assertEquals(before.rejected(), after.rejected());
        }
    }

    private static SessionError.TransportClosed assertRefused(ZmuxListener l) throws Exception {
        SessionError e;
        try (var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.defaults())) {
            e = c.awaitClosed();
        } catch (SessionClosedException closed) {
            assertInstanceOf(ConnectionRefusedException.class, closed);
            e = closed.error();
        } catch (IOException other) {
            throw new AssertionError("the client ended without the peer's refusal", other);
        }
        var t = assertInstanceOf(SessionError.TransportClosed.class, e, String.valueOf(e));
        assertTrue(t.remote(), String.valueOf(e));
        assertEquals(0x02, t.code(), String.valueOf(e));
        assertTrue(t.isConnectionRefused());
        return t;
    }
}
