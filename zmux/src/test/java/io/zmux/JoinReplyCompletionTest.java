package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Exercises the acceptor while its Reply has reached the peer and its write is still outstanding. */
@Timeout(60)
class JoinReplyCompletionTest {
    private static final class ReplyGate implements PipeWriter {
        private final PipeWriter delegate;
        private final CompletableFuture<Completion> replyDelivered = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private boolean leading = true, first = true;
        private int replyBytes;

        private final Framing framing;

        ReplyGate(PipeWriter delegate, Framing framing) {
            this.delegate = delegate;
            this.framing = framing;
            replyDelivered.thenAccept(completion -> release.thenRun(completion::completed));
        }

        @Override public void write(OutboundBatch batch, Completion completion) {
            if (leading) {
                leading = false;
                var all = java.nio.ByteBuffer.allocate(batch.bytes());
                for (int i = 0; i < batch.segmentCount(); i++) all.put(batch.segment(i).duplicate());
                if (LeadingParameters.isParameters(all.flip(), framing)) {
                    // The listener's parameters, ahead of the Reply on a new carrier (SPEC.md 13.2 rule 7).
                    delegate.write(batch, completion);
                    return;
                }
            }
            if (!first) {
                delegate.write(batch, completion);
                return;
            }
            first = false;
            replyBytes = batch.bytes();
            delegate.write(batch, new Completion() {
                @Override public void completed() { replyDelivered.complete(completion); }
                @Override public void failed(Throwable cause) {
                    replyDelivered.completeExceptionally(cause);
                    completion.failed(cause);
                }
            });
        }

        void awaitDelivery() throws Exception { replyDelivered.get(30, TimeUnit.SECONDS); }
        void release() { release.complete(null); }
        @Override public void close() { delegate.close(); }
        @Override public void abort(Throwable cause) { delegate.abort(cause); }
    }

    private static void join(RecordMode mode, Framing framing, boolean changeGeneration) throws Exception {
        try (var loops = EventLoops.create(2)) {
            ZmuxConfig cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .scheduling(Scheduling.builder().noProbation().build())
                    .timeouts(Timeouts.builder().joinTimeout(Duration.ofMinutes(1)).build())
                    .security(SecurityConfig.builder().allowRecordMode((carrier, recordMode, peer) -> true).build()).build();
            try (var f = new SessionTestSupport.Fixture(cfg)) {
                PipeIo[] pair = MemoryPipe.pair(framing);
                var gate = new ReplyGate(pair[1].writer(), framing);
                PipeIo server = PipeIo.of(pair[1].reader(), gate).withFraming(framing).withLabel("memory");
                try {
                    var handled = f.listener.adapter().handle(bound(server, mode), JoinHint.inBand(null));
                    var pipe = f.client.addPipe(bound(pair[0], mode),
                            PipeOptions.builder().recordMode(mode).returnOnReply(true).build());
                    gate.awaitDelivery();

                    if (changeGeneration) {
                        var policy = f.server.membership().sessionPolicy();
                        f.server.membership().setSessionPolicy(policy.withRevision(1).withRevokeJoinAuthorization(true));
                        gate.release();
                        assertThrows(JoinAuthorizationChangedException.class, handled::awaitSetup);
                        assertEquals(1, f.server.pipes().size());
                    } else {
                        assertEquals(1, f.server.pipes().size());
                        try (var stream = f.client.openBi(Preamble.EMPTY)) {
                            byte[] payload = {1, 3, 5};
                            stream.write(payload);
                            stream.finish();
                            gate.release();
                            handled.awaitSetup();
                            try (var peer = f.server.acceptBi()) {
                                assertArrayEquals(payload, peer.readToEnd(16));
                            }
                        }
                        assertTrue(f.server.pipes().stream().anyMatch(p -> p.id().equals(pipe.id())));
                        assertEquals(0, f.server.stats().pipeFailures());
                        assertEquals(0, f.client.stats().pipeFailures());
                    }
                } finally {
                    gate.release();
                }
            }
        }
    }

    @Test void verifiedReplyAndConfirmRetireTheirTimersBeforePublication() throws Exception {
        var clock = new ManualClock();
        var deadline = Duration.ofMillis(5);
        try (var loops = EventLoops.create(1)) {
            var client = SessionTestSupport.configBuilder(loops, 2)
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .timeouts(Timeouts.builder().joinTimeout(deadline).build()).build();
            var server = SessionTestSupport.configBuilder(loops, 2)
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .timeouts(Timeouts.builder().joinTimeout(deadline.multipliedBy(2)).build()).build();
            var fixture = new SessionTestSupport.Fixture(client, server, MemoryPipe.pair(Framing.BYTE_STREAM));
            try {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var gate = new ReplyGate(pair[1].writer(), Framing.BYTE_STREAM);
                try {
                    var handled = fixture.listener.adapter().handle(pair[1].withHalves(pair[1].reader(), gate), JoinHint.inBand(null));
                    long start = clock.now();
                    var confirm = new SessionTestSupport.LateConfirm(pair[0].writer(), delivery -> {
                        // The writer has reported completion, but publication is queued.
                        clock.advance(deadline);
                        delivery.run();
                    });
                    var io = pair[0].withHalves(pair[0].reader(), confirm);
                    var join = fixture.client.driver.addPipe(io, PipeOptions.defaults().join());
                    join.get(5, TimeUnit.SECONDS);
                    // MemoryPipe completes the Confirm write when the reader releases its bytes.
                    confirm.delivered.get(5, TimeUnit.SECONDS);
                    assertEquals(start + deadline.toNanos(), clock.now());
                    clock.advance(deadline);
                    // Run the listener's due timers while the Reply receipt still blocks publication.
                    SessionTestSupport.afterRound(fixture.server);
                    assertFalse(join.confirmation().isCompletedExceptionally());
                    gate.release();
                    handled.awaitSetup();
                } finally {
                    gate.release();
                }
            } finally {
                fixture.client.abort(0, "test complete");
                fixture.server.abort(0, "test complete");
                fixture.close(clock);
            }
        }
    }

    @Test
    @Timeout(15)
    void timedOutReplySettlesItsLateCarrierPrefixAgainstTheOriginalDispatch() throws Exception {
        var clock = new ManualClock();
        var deadline = Duration.ofMillis(5);
        try (var loops = EventLoops.create(2)) {
            var config = SessionTestSupport.configBuilder(loops, 4).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).timeouts(Timeouts.builder().joinTimeout(deadline).build()).shaping(ShapingConfig.builder().handshakeShaper(view -> view.message().equals("reply")
                            ? new io.zmux.carrier.HandshakeShaper.UnitPlan(700, 0, 0, null)
                            : io.zmux.carrier.HandshakeShaper.UnitPlan.NONE).build())
                                    .security(SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> true).build()).build();
            try (var fixture = new SessionTestSupport.Fixture(config)) {
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var gate = new ReplyGate(pair[1].writer(), Framing.BYTE_STREAM);
                try {
                    var server = pair[1].withHalves(pair[1].reader(), gate);
                    var admission = fixture.listener.adapter().handle(server, JoinHint.inBand(null));
                    // A late Reply receipt alone does not imply a missing Confirm.
                    var releaseConfirm = new CompletableFuture<Runnable>();
                    var client = pair[0].withHalves(pair[0].reader(), new SessionTestSupport.LateConfirm(pair[0].writer(), releaseConfirm::complete));
                    var joined = fixture.client.driver.addPipe(client, PipeOptions.builder()
                            .recordMode(RecordMode.SEALED).returnOnReply(true).build().join());
                    gate.awaitDelivery();
                    joined.get(5, TimeUnit.SECONDS);

                    // Delivery can precede the end of the server round that publishes the reservation.
                    SessionTestSupport.await(fixture.server,
                            () -> TestBudgets.account(fixture.server.shaping().stats(), "handshake").reservedBytes() > 0);
                    var stats = fixture.server.shaping().stats();
                    var dispatched = TestBudgets.account(stats, "handshake");
                    long baseline = TestBudgets.account(stats, "ongoing").baselineBytes().orElseThrow();
                    long padding = dispatched.reservedBytes();
                    assertTrue(padding > 0);
                    var confirm = releaseConfirm.get(5, TimeUnit.SECONDS);
                    clock.advance(deadline);
                    assertThrows(JoinTimeoutException.class, admission::awaitSetup);
                    confirm.run();
                    assertEquals(padding, TestBudgets.account(fixture.server.shaping().stats(), "handshake").reservedBytes());
                    gate.release();
                    // The readings are the loop's: wait for the turn that settles the late prefix.
                    SessionTestSupport.await(fixture.server,
                            () -> TestBudgets.account(fixture.server.shaping().stats(), "handshake").reservedBytes() == 0);
                    var completed = TestBudgets.account(fixture.server.shaping().stats(), "handshake");
                    assertEquals(0, completed.reservedBytes());
                    assertEquals(0, completed.unresolvedBytes());
                    assertEquals(dispatched.consumedBytes() + padding, completed.consumedBytes());
                    assertEquals(baseline + gate.replyBytes - padding,
                            TestBudgets.account(fixture.server.shaping().stats(), "ongoing").baselineBytes().orElseThrow());
                } finally {
                    gate.release();
                    fixture.client.abort(0x10, "test complete");
                    fixture.server.abort(0x10, "test complete");
                    clock.advance(Duration.ofMinutes(1));
                }
            }
        }
    }

    private static PipeIo bound(PipeIo carrier, RecordMode mode) {
        return mode == RecordMode.BOUND ? carrier.withCapabilities(caps -> caps.exporter((label, context, length) -> new byte[length]).carrierSecure(true)) : carrier;
    }

    @Test void sealedOnMessages() throws Exception { join(RecordMode.SEALED, Framing.MESSAGES, false); }
    @Test void boundOnMessages() throws Exception { join(RecordMode.BOUND, Framing.MESSAGES, false); }
    @Test void sealedOnAByteStream() throws Exception { join(RecordMode.SEALED, Framing.BYTE_STREAM, false); }
    @Test void sealedAuthorizationChangesAfterReply() throws Exception { join(RecordMode.SEALED, Framing.BYTE_STREAM, true); }
    @Test void boundAuthorizationChangesAfterReply() throws Exception { join(RecordMode.BOUND, Framing.MESSAGES, true); }
}
