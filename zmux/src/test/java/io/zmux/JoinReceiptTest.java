package io.zmux;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;

import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class JoinReceiptTest {
    // Ahead of every delayed ACK: a jump to the deadline leaves none overdue.
    private static final long PROOF_DEADLINE = ManualClock.ACK_DELAY_NANOS / 2;

    private static ZmuxConfig config(EventLoops loops, int cap) {
        return configBuilder(loops, cap).build();
    }

    private static ZmuxConfig.Builder configBuilder(EventLoops loops, int cap) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                .multipath(MultipathConfig.builder().steadyAttachments(cap)
                        .joinHeadroom(0)
                        .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build());
    }

    @Test void proofDeliveredAfterTimeoutCannotChangeAnyHandleOrRepeatTheOutcome() throws Exception {
        // HS-22.
        var release = new CompletableFuture<Runnable>();
        try (var loops = EventLoops.create(2)) {
            var client = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .timeouts(Timeouts.builder().joinTimeout(Duration.ofMillis(750)).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(config(loops, 4))).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, client); var s = listener.accept()) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(pair[1], JoinHint.inBand(null));
                var pipe = c.addPipe(PipeIo.of(pair[0].reader(), new SessionTestSupport.LateConfirm(pair[0].writer(), release::complete)),
                        PeerAttachedTest.NO_WAIT);
                var other = c.pipes().stream().filter(p -> p.id().equals(pipe.id())).findFirst().orElseThrow();
                var waiting = other.waitAttached();
                var confirm = release.get(5, TimeUnit.SECONDS);
                try {
                    var reason = assertThrows(ExecutionException.class, () -> waiting.get(5, TimeUnit.SECONDS)).getCause();
                    assertInstanceOf(JoinTimeoutException.class, reason);
                    assertSame(reason, assertThrows(JoinTimeoutException.class, pipe::awaitAttached));
                } finally { confirm.run(); }
                assertThrows(JoinTimeoutException.class, other::awaitAttached);
                SealTest.echo(c, s);
            }
        }
    }

    @Test void aWinningFailureFinishesRetirementBeforePublishingConfirmation() throws Exception {
        // HS-23.
        try (var loops = EventLoops.create(2); var f = new SessionTestSupport.Fixture(config(loops, 4));
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var attempt = new io.zmux.internal.loop.SessionRuntime.JoinAttempt();
            var retiring = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var failure = new JoinTimeoutException();
            var reported = workers.submit(() -> attempt.report(failure, () -> {
                retiring.complete(null);
                release.join();
            }));
            var lateProof = new CompletableFuture<CompletableFuture<Throwable>>();
            try {
                retiring.get(3, TimeUnit.SECONDS);
                var nextCallback = new CompletableFuture<Void>();
                f.client.driver.publishCompletion(() -> lateProof.complete(attempt.report(null)));
                f.client.driver.publishCompletion(() -> nextCallback.complete(null));
                nextCallback.get(3, TimeUnit.SECONDS);
                assertFalse(lateProof.get(3, TimeUnit.SECONDS).isDone());
                assertFalse(attempt.confirmation().isDone());
            } finally {
                release.complete(null);
            }
            assertSame(failure, reported.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
            assertSame(failure, lateProof.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
            assertSame(failure, assertThrows(ExecutionException.class, () -> attempt.confirmation().get()).getCause());
        }
    }

    /**
     * The owner registers the proof wait and its deadline in one turn. The clock does not show that deadline while
     * another protocol timer, such as the randomly drawn first idle probe, is due earlier.
     */
    private static void awaitProofWait(ZmuxSession session) throws Exception {
        SessionTestSupport.await(session, () -> (boolean) session.run(op -> io.zmux.internal.core.CoreProbe.peerAttachedWaiting(session.core)));
    }

    /** A send-only join's proof must travel on the bootstrap pipe. Hold that exact write in flight. */
    private static final class AckGate implements PipeWriter {
        private final PipeWriter inner;
        private final CompletableFuture<Runnable> delivery = new CompletableFuture<>();
        private volatile boolean armed;

        AckGate(PipeWriter inner) { this.inner = inner; }

        @Override public void write(OutboundBatch batch, Completion done) {
            if (armed) {
                var bytes = java.nio.ByteBuffer.allocate(batch.bytes());
                for (int i = 0; i < batch.segmentCount(); i++) bytes.put(batch.segment(i));
                if (ShapingTest.Recorder.carriesPipeAck(bytes.array(), ack -> ack.pipeId != 0 && ack.position > 0)) {
                    armed = false;
                    delivery.complete(() -> inner.write(batch, done));
                    return;
                }
            }
            inner.write(batch, done);
        }

        @Override public void close() { inner.close(); }
    }

    /** After the proof verdict, let delayed ACKs flow for the full echo on the surviving pipes. */
    private static void echo(ZmuxSession client, ZmuxSession server, ManualClock clock,
                             ExecutorService workers) throws Exception {
        var echoed = CompletableFuture.runAsync(() -> {
            try { SealTest.echo(client, server); }
            catch (Exception e) { throw new CompletionException(e); }
        }, workers);
        var delay = Duration.ofNanos((long) client.run(op -> io.zmux.internal.core.CoreProbe.ackDelay(client.core)));
        SessionTestSupport.awaitWithAcks(clock, delay, echoed, CompletableFuture::get);
        echoed.get();
    }

    @Test void latePipeAckCannotReviveAJoinAfterItsCallerDeadline() throws Exception {
        // HS-23, HS-24.
        for (boolean early : new boolean[]{false, true}) {
            try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor();
                 var listener = Zmux.listener(ListenerConfig.of(config(loops, 4)))) {
                var clock = new ManualClock();
                var cfg = ZmuxConfig.builder()
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                        .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                        .timeouts(Timeouts.builder().joinTimeout(Duration.ofMinutes(1)).build())
                        .build();
                var bootstrap = MemoryPipe.pair(Framing.BYTE_STREAM);
                var ack = new AckGate(bootstrap[1].writer());
                listener.adapter().handle(PipeIo.of(bootstrap[1].reader(), ack), JoinHint.inBand(null));
                try (var c = Zmux.start(bootstrap[0], Role.CLIENT, cfg); var s = listener.accept()) {
                    ack.armed = true;
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var incoming = listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    var opts = PipeOptions.builder().direction(PipeOptions.Direction.SEND_ONLY).returnOnReply(early).build();
                    long deadline = PROOF_DEADLINE;
                    var attempt = c.driver.addPipe(pair[0], opts.join());
                    attempt.get(5, TimeUnit.SECONDS);
                    var adding = workers.submit(() -> c.joinCarrier(attempt, opts, deadline));
                    incoming.awaitSetup();
                    Runnable deliver = ack.delivery.get(5, TimeUnit.SECONDS);
                    var observed = c.pipes().stream().filter(p -> !PipeId.BOOTSTRAP.equals(p.id())).findFirst().orElseThrow();
                    ZmuxPipe returned = early ? adding.get(1, TimeUnit.SECONDS) : observed;
                    Throwable reason;
                    try {
                        var attached = observed.waitAttached();
                        assertFalse(attached.isDone(), "the peer's positive PIPE_ACK is still in flight");
                        awaitProofWait(c);
                        clock.jump(Duration.ofNanos(deadline));
                        c.driver.executeCarrier(() -> io.zmux.internal.core.ObserverFixture.wakeWaiters(c.core));
                        reason = early ? assertThrows(JoinTimeoutException.class, returned::awaitAttached)
                                : assertThrows(ExecutionException.class, () -> adding.get(5, TimeUnit.SECONDS)).getCause();
                        assertInstanceOf(JoinTimeoutException.class, reason);
                        SessionTestSupport.inactive(observed);
                        assertFalse(PeerAttachedTest.held(c, observed));
                        assertTrue(c.observation().pipeStats().stream().noneMatch(st -> st.pipe().equals(observed.id())));
                        assertSame(reason, assertThrows(ExecutionException.class, () -> attached.get(5, TimeUnit.SECONDS)).getCause());
                    } finally {
                        deliver.run();
                    }
                    echo(c, s, clock, workers); // The bootstrap consumed the released ACK before the echo response.
                    assertSame(reason, assertThrows(JoinTimeoutException.class, observed::awaitAttached));
                    assertSame(reason, assertThrows(JoinTimeoutException.class, returned::awaitAttached));
                    assertEquals(java.util.List.of(PipeId.BOOTSTRAP), c.pipes().stream().map(ZmuxPipe::id).toList());
                }
            }
        }
    }

    // Fix the proof clock on each side of the deadline while the real Confirm is held.
    @Test void confirmationBeforeAtAndAfterTheDeadlineUsesOneReceipt() throws Exception {
        // HS-22.
        for (boolean early : new boolean[]{false, true}) for (int offset : new int[]{-1, 0, 1}) {
            var clock = new ManualClock();
            try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor();
                 var l = Zmux.listener(ListenerConfig.of(config(loops, 4))).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, configBuilder(loops, 4)
                         .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build());
                 var server = l.accept()) {
                var send = new CompletableFuture<Runnable>();
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(pair[1], JoinHint.inBand(null));
                var opts = PipeOptions.builder().returnOnReply(early).build();
                long deadline = PROOF_DEADLINE;
                var attempt = c.driver.addPipe(PipeIo.of(pair[0].reader(), new SessionTestSupport.LateConfirm(pair[0].writer(), send::complete)), opts.join());
                attempt.get(5, TimeUnit.SECONDS);
                var joining = workers.submit(() -> c.joinCarrier(attempt, opts, deadline));
                awaitProofWait(c);
                var handle = early ? joining.get(5, TimeUnit.SECONDS)
                        : c.pipes().stream().filter(p -> !p.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow();
                var waiting = handle.waitAttached();
                clock.jump(Duration.ofNanos(deadline + offset));
                send.get(5, TimeUnit.SECONDS).run();
                if (offset < 0) {
                    assertEquals(handle.id(), joining.get(5, TimeUnit.SECONDS).id());
                    waiting.get(5, TimeUnit.SECONDS);
                } else {
                    var error = assertThrows(ExecutionException.class, () -> waiting.get(5, TimeUnit.SECONDS)).getCause();
                    assertInstanceOf(JoinTimeoutException.class, error);
                    if (!early) assertSame(error, assertThrows(ExecutionException.class, () -> joining.get(5, TimeUnit.SECONDS)).getCause());
                }
                echo(c, server, clock, workers);
            }
        }
    }

    @Test void aLostCarrierAndAHandshakeTimeoutHaveDifferentOutcomes() throws Exception {
        // HS-24.
        for (boolean timeout : new boolean[]{false, true}) {
            try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                var config = ZmuxConfig.builder()
                        .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                        .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                        .timeouts(Timeouts.builder().noMaxIdleTimeout().joinTimeout(Duration.ofSeconds(10)).build()).build();
                try (var f = new SessionTestSupport.Fixture(config)) {
                    var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var sawHello = TakeoverTest.reading(p[1]);
                    var adding = workers.submit(() -> f.client.addPipe(p[0], PipeOptions.defaults()));
                    assertNotNull(sawHello.poll(3, TimeUnit.SECONDS));
                    PipeStats.Failure reportedFailure = null;
                    if (timeout) {
                        // The hello arrived, but the peer will never send a reply. Advance only the
                        // core timer on the real owner, before the driver's Join gate can fire.
                        var driver = f.client.driver;
                        var advanced = new CompletableFuture<PipeStats.Failure>();
                        driver.loop().execute(() -> {
                            try {
                                var core = driver.core();
                                core.handleTimeout(core.now() + core.joinDeadline());
                                // Read the failed core attachment before the driver drains the abort.
                                var failed = f.client.observation().pipeStats().stream().filter(stats -> stats.failure() != null)
                                        .findFirst().orElseThrow();
                                driver.roundEnd();
                                advanced.complete(failed.failure());
                            } catch (RuntimeException | AssertionError failure) {
                                advanced.completeExceptionally(failure);
                            }
                        });
                        reportedFailure = advanced.get(3, TimeUnit.SECONDS);
                    } else {
                        p[1].writer().close();
                    }
                    var error = assertThrows(ExecutionException.class, () -> adding.get(3, TimeUnit.SECONDS)).getCause();
                    if (timeout) {
                        assertInstanceOf(JoinTimeoutException.class, error);
                        assertNotNull(reportedFailure);
                        assertEquals(io.zmux.internal.wire.TransportError.PIPE_FAILED, reportedFailure.code());
                        assertSame(error, reportedFailure.cause());
                    } else {
                        assertInstanceOf(PipeGoneException.class, error);
                    }
                    p[1].reader().close();
                    p[1].writer().close();
                }
            }
        }
    }

    @Test void malformedReplyPreservesTheHandshakeErrorInTheOutcome() throws Exception {
        // HS-24.
        try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor();
             var f = new SessionTestSupport.Fixture(config(loops, 4))) {
            var p = MemoryPipe.pair(Framing.MESSAGES);
            var hello = TakeoverTest.reading(p[1]);
            var adding = workers.submit(() -> f.client.addPipe(p[0], PipeOptions.defaults()));
            assertNotNull(hello.poll(3, TimeUnit.SECONDS));
            p[1].writer().write(OutboundBatch.of(java.nio.ByteBuffer.wrap(new byte[]{0})), new PipeWriter.Completion() {
                @Override public void completed() {}
                @Override public void failed(Throwable error) { throw new AssertionError(error); }
            });
            var error = assertThrows(ExecutionException.class, () -> adding.get(3, TimeUnit.SECONDS)).getCause();
            var handshake = assertInstanceOf(io.zmux.seal.SecureCarrierException.class, error);
            assertEquals(io.zmux.seal.SecureCarrierException.Kind.MALFORMED, handshake.kind());
            p[1].reader().close();
            p[1].writer().close();
        }
    }

    @Test void capacityChangeReportsTheCarrierItJoins() throws Exception {
        try (var loops = EventLoops.create(2); var f = new SessionTestSupport.Fixture(config(loops, 4))) {
            f.listener.drain("joins remain open");
            var snapshot = f.client.membership().capacity();
            var member = new MemberSpec("", List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())));
            try (var change = f.client.membership().beginChange(ChangeRequest.builder(snapshot.policyRevision(), snapshot.observed(), Duration.ofSeconds(45)).add(List.of(member)).build())) {
                var attempt = change.startMember(0, request -> {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    f.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    return new CarrierOpener.Opened(List.of(pair[0]));
                });
                assertEquals(Attempt.Disposition.CONFIRMED, attempt.completion().get(30, TimeUnit.SECONDS).disposition());
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
                PipeId id = attempt.completion().join().pipes().getFirst();
                assertTrue(f.server.pipes().stream().anyMatch(pipe -> pipe.id().equals(id)));
            }
        }
    }

    @Test void aModeRefusalNeverReachesTheAuthorizer() throws Exception {
        // HS-20: the local record-mode check precedes the host authorizer, so the refusal names no assigned id.
        var authorized = new CompletableFuture<PipeId>();
        try (var loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder()
                            .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).authorizeJoin(request -> authorized.complete(request.pipe())).steadyAttachments(4).build())
                    .security(SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> false).build())
                    .build();
            try (var f = new SessionTestSupport.Fixture(config)) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                var handled = f.listener.adapter().handle(p[1], JoinHint.inBand(null));
                assertThrows(IOException.class, () -> f.client.addPipe(p[0], PipeOptions.defaults()));
                var inboundError = assertThrows(IOException.class, handled::awaitSetup);
                assertFalse(inboundError instanceof JoinRefusedException, inboundError::toString);
                assertFalse(authorized.isDone(), "the authorizer ran for a mode refusal");
            }
        }
    }

    @Test void peerLimitRefusesTheAdditionalAttachment() throws Exception {
        try (var loops = EventLoops.create(2);
             var listener = Zmux.listener(ListenerConfig.of(config(loops, 2))).serve(NetworkTest.any());
             var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config(loops, 6)); var server = listener.accept()) {
            client.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
            assertThrows(JoinRefusedException.class, () -> client.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults()));
            assertEquals(2, server.pipes().size());
        }
    }

    @SuppressWarnings("try") // Close races a deliberately incomplete Reply.
    @Test void withdrawalAndListenerStopHaveDistinctInboundOutcomes() throws Exception {
        // HS-04, HS-24.
        for (boolean stop : new boolean[]{false, true}) {
            try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor();
                 var listener = Zmux.listener(ListenerConfig.of(config(loops, 4))).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config(loops, 4)); var server = listener.accept()) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var reply = new CompletableFuture<PipeWriter.Completion>();
                var writer = new PipeWriter() {
                    @Override public void write(OutboundBatch b, Completion done) { reply.complete(done); }
                    @Override public void close() { pair[1].writer().close(); }
                };
                var h = listener.adapter().handle(PipeIo.of(pair[1].reader(), writer), JoinHint.inBand(null));
                var join = workers.submit(() -> client.addPipe(pair[0], PipeOptions.defaults()));
                var completion = reply.get(5, TimeUnit.SECONDS);
                try {
                    if (stop) listener.close(); else io.zmux.internal.spi.AdapterPorts.setup(h).interrupt();
                    Throwable reason = assertThrows(IOException.class, h::awaitSetup);
                    if (stop) assertInstanceOf(ListenerClosedException.class, reason);
                    else assertInstanceOf(java.io.InterruptedIOException.class, reason);
                    assertEquals(1, server.pipes().size());
                } finally { completion.failed(new IOException("fixture released")); }
                assertThrows(ExecutionException.class, () -> join.get(5, TimeUnit.SECONDS));
            }
        }
    }
}
