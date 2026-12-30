package io.zmux;

import io.zmux.helper.PacketStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(60)
final class LayeredApiTest {
    @Test void listenerOwnsTheOnlyBudget() {
        var cfg = ZmuxConfig.builder().memoryBudget(MemoryBudget.unlimited()).build();
        var error = assertThrows(IllegalArgumentException.class, () -> ListenerConfig.of(cfg));
        assertTrue(error.getMessage().contains("listener.session.memoryBudget"));
    }

    @Test void earlyPresentationBorrowsTheCarrierAndNeverCallsTheCredential() {
        var capabilities = io.zmux.carrier.PipeIo.Capabilities.builder().outerSecurity(Admission.OuterSecurity.EARLY_DATA).build();
        var closes = new java.util.concurrent.atomic.AtomicInteger();
        var writer = new io.zmux.carrier.PipeWriter() {
            @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) { fail(); }
            @Override public void close() { closes.incrementAndGet(); }
        };
        var pipe = io.zmux.carrier.PipeIo.of(io.zmux.carrier.PipeIo.NO_READER, writer,
                io.zmux.carrier.Framing.BYTE_STREAM, null, null, capabilities);
        var credential = new CarrierCredential() {
            @Override public byte[] prefix(Admission.CarrierInfo info) { return fail(); }
            @Override public HeaderField header(Admission.CarrierInfo info) { return fail(); }
        };
        assertThrows(NotEstablishedException.class, () -> Zmux.presentPipe(pipe, credential));
        assertEquals(0, closes.get());
        writer.close();
    }

    @RepeatedTest(200) void immediateAdmissionsDoNotNeedAnOwnerTurn() throws Exception {
        var cfg = ZmuxConfig.builder().enableDatagrams(true).build();
        try (var pair = Pair.memory(cfg)) {
            var session = pair.client();
            var membership = session.membership();
            var policy = membership.sessionPolicy().withRevision(1).withAuthorizeJoin(join -> false)
                    .withStabilityHold(Duration.ofSeconds(Long.MAX_VALUE));
            membership.setSessionPolicy(policy);
            assertThrows(IllegalArgumentException.class, () -> membership.setSessionPolicy(policy.withAuthorizeJoin(join -> true)));
            assertTrue(membership.memberOf(PipeId.BOOTSTRAP).isPresent());
            var packets = PacketStream.open(session, Preamble.EMPTY,
                    new PacketStream.Options(PacketStream.SendPolicy.STREAM_ONLY, 32));
            var entered = new java.util.concurrent.CompletableFuture<Void>();
            var release = new java.util.concurrent.CompletableFuture<Void>();
            var callback = new io.zmux.internal.loop.SerialCallbacks(session.driver);
            var result = new java.util.concurrent.CompletableFuture<ZmuxStream>();
            session.driver.loop().execute(() -> {
                entered.complete(null);
                release.join();
            });
            ZmuxStream stream;
            try {
                entered.get(5, java.util.concurrent.TimeUnit.SECONDS);
                callback.execute(() -> {
                    try {
                        assertSame(policy, membership.sessionPolicy());
                        session.datagrams().trySendDatagram(java.nio.ByteBuffer.wrap(new byte[]{9}));
                        assertEquals(PacketStream.PacketForm.CAPSULE_QUEUED,
                                packets.trySendPacket(0, java.nio.ByteBuffer.wrap(new byte[]{8})));
                        result.complete(session.tryOpenBi());
                    } catch (Throwable failure) {
                        result.completeExceptionally(failure);
                    }
                });
                stream = result.get(5, java.util.concurrent.TimeUnit.SECONDS);
            } finally {
                release.complete(null);
                callback.close();
                packets.close();
            }
            try (stream) {
                assertArrayEquals(new byte[]{9}, pair.server().datagrams().receiveDatagram());
                stream.finish();
            }
            session.close();
            session.awaitClosed();
            assertSame(policy, membership.sessionPolicy());
        }
    }

    @Test void immutableGroupsKeepExplicitChoices() {
        var settings = MultipathConfig.builder().steadyAttachments(3).joinHeadroom(1).build();
        var edited = settings.toBuilder().steadyAttachments(5).build();
        assertEquals(0, settings.localCarriers());
        assertEquals(0, edited.localCarriers());
        var config = ZmuxConfig.builder().datagram(DatagramConfig.builder().noStreamQueue().build())
                .timeouts(Timeouts.builder().noHandshakeTimeout().build()).build();
        assertFalse(config.enableDatagrams());
        assertTrue(config.datagram().streamQueue().isEmpty());
        assertThrows(IllegalArgumentException.class, () -> ListenerConfig.of(config));
    }

    @Test void shutdownWaitersSeeOneOutcome() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            for (int i = 0; i < 200; i++) {
                try (var pair = Pair.memory(config)) {
                    var client = pair.client();
                    assertSame(client.adapter(), client.adapter());
                    var primary = client.pipe(0);
                    assertSame(primary.adapter(), primary.adapter());
                    assertSame(client.membership(), client.membership());
                    assertSame(client.security(), client.security());
                    assertSame(client.shaping(), client.shaping());
                    assertSame(client.observation(), client.observation());
                    assertSame(client.tuning(), client.tuning());
                    assertEquals(DrainOutcome.PENDING, client.stats().drainOutcome());
                    var first = client.shutdownAsync(0, "");
                    client.shutdown(0, "");
                    first.get();
                    assertEquals(DrainOutcome.HANDED_OFF, client.stats().drainOutcome());
                    var peer = pair.server();
                    peer.awaitClosed();
                    peer.shutdownAsync(0, "").get();
                    peer.shutdown(0, "");
                    assertEquals(DrainOutcome.HANDED_OFF, peer.stats().drainOutcome());
                }
            }
        }
    }

    @RepeatedTest(200) void peerClosesImmediatelyAfterReadingTheReply() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.defaults());
             var request = pair.client().openBi(Preamble.EMPTY);
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            request.write(new byte[]{1});
            request.finish();
            try (var reply = pair.server().acceptBi()) {
                assertArrayEquals(new byte[]{1}, reply.readToEnd(1));
                var client = workers.submit(() -> {
                    assertArrayEquals(new byte[]{2}, request.readToEnd(1));
                    pair.client().close();
                    pair.client().shutdown(0, "");
                    return pair.client().stats().drainOutcome();
                });
                reply.write(new byte[]{2});
                reply.finish();
                pair.server().shutdown(0, "");
                assertEquals(DrainOutcome.HANDED_OFF, client.get());
                assertEquals(DrainOutcome.HANDED_OFF, pair.server().stats().drainOutcome());
            }
        }
    }

    @RepeatedTest(200) void simultaneousGracefulShutdown() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.defaults())) {
            var client = pair.client().shutdownAsync(0, "");
            pair.server().shutdown(0, "");
            client.get();
            assertEquals(DrainOutcome.HANDED_OFF, pair.client().stats().drainOutcome());
            assertEquals(DrainOutcome.HANDED_OFF, pair.server().stats().drainOutcome());
        }
    }

    @RepeatedTest(200) void peerErrorIsIndependentOfDrain() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.defaults())) {
            pair.client().close(7, "declined");
            pair.server().awaitClosed();
            var failure = assertThrows(SessionClosedException.class, () -> pair.server().shutdown(0, ""));
            assertEquals(new SessionError.ApplicationClosed(7, "declined", true), failure.error());
            assertEquals(0, failure.getSuppressed().length);
            assertEquals(DrainOutcome.HANDED_OFF, pair.server().stats().drainOutcome());
        }
    }

    @RepeatedTest(200) void peerCloseWithAFlowControlledTail() throws Exception {
        var config = ZmuxConfig.builder().windows(Windows.builder().initialStreamReceiveWindow(4096)
                .maxStreamReceiveWindow(4096).sendBuffer(16384).build()).build();
        for (int code : new int[]{0, 7}) {
            try (var pair = Pair.memory(config); var stream = pair.server().openUni(Preamble.EMPTY)) {
                stream.write(new byte[8192]);
                stream.finish();
                try (var unread = pair.client().acceptUni()) {
                    assertNotNull(unread);
                    pair.client().close(code, "");
                    pair.server().awaitClosed();
                    assertEquals(DrainOutcome.INCOMPLETE, pair.server().stats().drainOutcome());
                    if (code == 0) {
                        assertThrows(DrainIncompleteException.class, () -> pair.server().shutdown(0, ""));
                    } else {
                        var error = assertThrows(SessionClosedException.class, () -> pair.server().shutdown(0, ""));
                        assertInstanceOf(DrainIncompleteException.class, error.getSuppressed()[0]);
                    }
                }
            }
        }
    }

    @RepeatedTest(200) void shutdownDeadlineCannotGiveSuccessForAnOpenStream() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.defaults());
             var stream = pair.client().openBi(Preamble.EMPTY)) {
            stream.pinId();
            assertThrows(SocketTimeoutException.class, () -> pair.client().shutdown(0, "", Duration.ZERO));
            pair.client().awaitClosed();
            assertEquals(DrainOutcome.INCOMPLETE, pair.client().stats().drainOutcome());
            assertThrows(DrainIncompleteException.class, () -> pair.client().shutdown(0, ""));
        }
    }

    @RepeatedTest(200) void listenerBoundFailsEveryObserverOfAnUndrainedSession() throws Exception {
        var cfg = ZmuxConfig.defaults();
        var pipes = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
        try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
            assertSame(listener.adapter(), listener.adapter());
            listener.adapter().handle(pipes[1], JoinHint.inBand(TestAddr.peer("shutdown")));
            try (var client = Zmux.start(pipes[0], Role.CLIENT, cfg);
                 var server = listener.accept();
                 var stream = server.openBi(Preamble.EMPTY)) {
                stream.pinId();
                // Once taken, the stream leaves nothing for the client's read drain to wait for; an unreachable handle releases it.
                try (var taken = client.acceptBi()) {
                    assertNotNull(taken);
                    var first = listener.shutdownAsync(1, "held");
                    assertThrows(SocketTimeoutException.class, () -> listener.shutdown(2, "late", Duration.ZERO));
                    var failure = assertThrows(ExecutionException.class, first::get);
                    assertInstanceOf(DrainIncompleteException.class, failure.getCause());
                    assertThrows(DrainIncompleteException.class, () -> listener.shutdown(3, "closed"));
                    var end = assertInstanceOf(SessionError.ApplicationClosed.class, client.awaitClosed());
                    assertEquals(1, end.code());
                }
            }
        }
    }

    @RepeatedTest(200) void blockingEntryOnOwnerIsRejectedBeforeStartingWork() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.defaults());
             var listener = Zmux.listener(ListenerConfig.defaults())) {
            var done = new java.util.concurrent.CompletableFuture<Void>();
            pair.client().driver.loop().execute(() -> {
                try {
                    assertThrows(IllegalStateException.class, () -> pair.client().shutdown(0, ""));
                    assertThrows(IllegalStateException.class, () -> listener.shutdown(0, ""));
                    assertThrows(IllegalStateException.class, () -> Zmux.dial(TestAddr.peer("dns"), DialOptions.DEFAULT));
                    assertThrows(IllegalStateException.class, () -> listener.serve(TestAddr.peer("dns")));
                    assertFalse(listener.isClosed());
                    done.complete(null);
                } catch (Throwable failure) {
                    done.completeExceptionally(failure);
                }
            });
            done.get();
        }
    }

    @RepeatedTest(200) void simultaneousDialerDesignationsCommitExactlyOneDirection() throws Exception {
        try (var pair = DuplicateTest.symmetric(ZmuxConfig.defaults());
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var gate = new CyclicBarrier(2);
            var session = pair.client();
            var local = workers.submit(() -> designate(session, gate, true));
            var remote = workers.submit(() -> designate(session, gate, false));
            boolean winner = local.get();
            assertNotEquals(winner, remote.get());
            session.membership().designateDialer(winner);
            assertThrows(IllegalStateException.class, () -> session.membership().designateDialer(!winner));
        }
    }

    private static boolean designate(ZmuxSession session, CyclicBarrier gate, boolean local) throws Exception {
        gate.await();
        try {
            session.membership().designateDialer(local);
            return true;
        } catch (IllegalStateException alreadyKnown) {
            return false;
        }
    }

    @Test void expiredBudgetAndUnknownHostCannotBecomeWildcardBinds() {
        var address = InetSocketAddress.createUnresolved("invalid host name", 1234);
        assertThrows(SocketTimeoutException.class, () -> new SocketTarget(address, 0).connect(DialOptions.DEFAULT.socketSetup()));
        try (var listener = Zmux.listener(ListenerConfig.defaults())) {
            var error = assertThrows(CarrierFailedException.class, () -> listener.serve(address));
            assertInstanceOf(java.net.UnknownHostException.class, error.getCause());
            assertTrue(error.getMessage().contains(address.getHostString()));
            assertTrue(error.getMessage().contains("1234"));
            assertFalse(listener.isClosed());
        }
    }

    @Test void unresolvedLoopbackHonoursTheSelectedPort() throws Exception {
        var cfg = ZmuxConfig.defaults();
        try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
            listener.serve(InetSocketAddress.createUnresolved("localhost", 0));
            var address = InetSocketAddress.createUnresolved("localhost", listener.localAddress().getPort());
            try (var client = Zmux.start(Zmux.dial(address, DialOptions.DEFAULT), Role.CLIENT, cfg);
                 var server = listener.accept()) {
                assertTrue(client.info().established());
                assertTrue(server.info().established());
            }
        }
    }
}
