package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class UnifiedApiTest {
    @Test void explicitCarrierLimitSurvivesEnvelopeChanges() {
        var automatic = CapacityLimits.defaults();
        int value = 2 * automatic.attachmentLimit();
        var fixed = automatic.withLocalCarriers(value);
        assertNotEquals(automatic, fixed);
        assertEquals(value, fixed.withJoinHeadroom(0).withSteadyAttachments(3).withPendingPeerJoins(1).localCarriers());
        assertEquals(0, automatic.withJoinHeadroom(0).withSteadyAttachments(3).localCarriers());
        assertEquals(automatic, fixed.withLocalCarriers(0));
    }

    @Test void tlsDialDoesNotDrawTheSessionShapingBudget() throws Exception {
        var draws = new java.util.concurrent.atomic.AtomicInteger();
        var config = ZmuxConfig.builder().shaping(ShapingConfig.builder().budget(() -> {
            draws.incrementAndGet();
            return io.zmux.shaping.ShapingBudget.LIGHTWEIGHT;
        }).build()).build();
        var server = ListenerConfig.builder().tls(TlsOptions.server(TestTls.server())).build();
        try (var listener = Zmux.listener(server).serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))) {
            var pipe = Zmux.dialTls(listener.localAddress(), TlsOptions.client(TestTls.client(), "localhost"),
                    DialOptions.from(config));
            assertEquals(0, draws.get());
            try (var session = Zmux.start(pipe, Role.CLIENT, config); var peer = listener.accept()) {
                assertTrue(session.info().established());
                assertTrue(peer.info().established());
                assertEquals(1, draws.get());
            }
        }
    }

    @RepeatedTest(200) void serveAndCloseReleaseTheSource() throws Exception {
        var listener = Zmux.listener(ListenerConfig.defaults());
        try (var source = java.nio.channels.ServerSocketChannel.open();
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            source.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            var serve = workers.submit(() -> {
                try { listener.serve(source); }
                catch (ListenerClosedException closed) { assertFalse(source.isOpen()); }
                return true;
            });
            listener.close();
            assertTrue(serve.get());
            assertFalse(source.isOpen());
        } finally {
            listener.close();
        }
    }

    @RepeatedTest(200) void pinAndObserve() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.builder().enableDatagrams(true).build());
             var stream = pair.client().openBi(Preamble.EMPTY)) {
            assertTrue(stream.id().isEmpty());
            var pin = stream.pinIdAsync();
            var observation = stream.id();
            long pinned = stream.pinId();
            assertEquals(pinned, pin.get());
            assertEquals(pinned, observation.orElse(pinned));
            assertEquals(pinned, stream.id().orElseThrow());
            try (var peer = pair.server().acceptBi()) {
                assertEquals(pinned, peer.id().orElseThrow());
                stream.sendDatagramWait(3, ByteBuffer.wrap(new byte[] {4}), DatagramSendOptions.INHERIT);
                var received = peer.receiveDatagram();
                assertSame(pair.client().meter(), pair.client().meter());
                assertEquals(3, received.context());
                assertArrayEquals(new byte[] {4}, received.payload());
                assertEquals(stream.maxDatagramPayload(3), stream.datagramPath(3).maxPayload());
            }
        }
    }

    @RepeatedTest(200) void cancellationWhilePresentingReleasesUndeliveredTcpPipe() throws Exception {
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var credential = new CarrierCredential() {
            @Override public byte[] prefix(Admission.CarrierInfo info) {
                entered.complete(null);
                release.join();
                return new byte[0];
            }
            @Override public HeaderField header(Admission.CarrierInfo info) { throw new AssertionError(); }
        };
        try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var dial = Zmux.dialAsync((InetSocketAddress) server.getLocalSocketAddress(), DialOptions.DEFAULT.withCredential(credential));
            try (var peer = server.accept()) {
                entered.get();
                assertTrue(dial.cancel(true));
                release.complete(null);
                assertEquals(-1, peer.getInputStream().read());
            } finally {
                release.complete(null);
            }
        }
    }

    @RepeatedTest(200) void delegatedTlsCancellationAfterHandshake() throws Exception {
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var credential = new CarrierCredential() {
            @Override public byte[] prefix(Admission.CarrierInfo info) {
                entered.complete(null);
                release.join();
                return new byte[] {1};
            }
            @Override public HeaderField header(Admission.CarrierInfo info) { throw new AssertionError(); }
        };
        var base = OpenRequest.bidi();
        var request = new OpenRequest(base.setup(), 1, base.stage(), base.need(), base.layout(), credential,
                base.timeout(), base.lifetime(), Attempt.Cause.BOOTSTRAP);
        try (var server = TestTls.server().getServerSocketFactory().createServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var opener = DialOptions.tls((InetSocketAddress) server.getLocalSocketAddress(),
                    TlsOptions.client(TestTls.client(), "localhost"));
            var opening = workers.submit(() -> opener.open(request));
            try (var peer = (javax.net.ssl.SSLSocket) server.accept()) {
                peer.startHandshake();
                entered.get();
                request.setup().cancel();
                release.complete(null);
                assertThrows(java.util.concurrent.ExecutionException.class, opening::get);
                try {
                    peer.getInputStream().transferTo(java.io.OutputStream.nullOutputStream());
                } catch (java.net.SocketException reset) {
                    // A reset also closes the undelivered transport.
                }
            } finally {
                release.complete(null);
            }
        }
    }

    @RepeatedTest(200) void listenerRegistrationAndLifetime() throws Exception {
        try (var listener = Zmux.listener(ListenerConfig.defaults());
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var remote = workers.submit(() -> Zmux.start(pair[1], Role.SERVER, ZmuxConfig.defaults()));
            var released = new CompletableFuture<Void>();
            try (var session = listener.open(request -> {
                assertSame(listener.outboundCredential(), request.credential());
                request.lifetime().onCancel(() -> released.complete(null));
                return new CarrierOpener.Opened(List.of(pair[0]));
            }, Role.CLIENT); var peer = remote.get()) {
                assertFalse(released.isDone());
                assertTrue(peer.info().established());
                assertThrows(IllegalArgumentException.class, () -> session.tuning().setScheduler(Direction.INBOUND, Scheduler.SPREAD_ETA));
                assertEquals(Scheduler.AFFINITY, session.tuning().scheduler(Direction.OUTBOUND));
            }
            released.get();
        }
    }
}
