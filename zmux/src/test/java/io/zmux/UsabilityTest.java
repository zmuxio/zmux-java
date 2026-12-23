package io.zmux;

import java.io.IOException;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Configuration errors before any byte, carrier ownership on every failure, the independent join
 * timeout, the unattended-resume event and the logger, the error names, and close after finish.
 */
@Timeout(30)
class UsabilityTest {
    private static final byte[] PSK = new byte[32];

    /** A pipe input that counts how often each half is closed and how many writes it took. */
    static final class Counting {
        final AtomicInteger readerClosed = new AtomicInteger(), writerClosed = new AtomicInteger(), writes = new AtomicInteger();
        private final java.util.concurrent.CountDownLatch closed = new java.util.concurrent.CountDownLatch(2);
        final PipeIo io;

        Counting(PipeIo base) {
            PipeReader r = base.reader();
            PipeWriter w = base.writer();
            PipeReader reader = new PipeReader() {
                @Override public void start(Sink sink) { r.start(sink); }
                @Override public void close() {
                    readerClosed.incrementAndGet();
                    try { r.close(); } finally { closed.countDown(); }
                }
            };
            PipeWriter writer = new PipeWriter() {
                @Override public void write(OutboundBatch batch, Completion done) { writes.incrementAndGet(); w.write(batch, done); }
                @Override public void close() {
                    writerClosed.incrementAndGet();
                    try { w.close(); } finally { closed.countDown(); }
                }
                @Override public void abort(Throwable cause) {
                    writerClosed.incrementAndGet();
                    try { w.abort(cause); } finally { closed.countDown(); }
                }
            };
            io = PipeIo.of(reader, writer);
        }

        /** Both halves closed exactly once, and nothing written. */
        void closedUnwritten() throws Exception {
            assertTrue(closed.await(20, java.util.concurrent.TimeUnit.SECONDS), "both carrier halves were closed");
            assertEquals(1, readerClosed.get(), "reader closed once");
            assertEquals(1, writerClosed.get(), "writer closed once");
            assertEquals(0, writes.get(), "no byte written");
        }
    }

    private static Counting counting() {
        return new Counting(MemoryPipe.pair(Framing.BYTE_STREAM)[0]);
    }

    @Test void multipathOrResumeWithoutASourceFailsBeforeAnyByteAndClosesTheCarrier() throws Exception {
        for (ZmuxConfig cfg : new ZmuxConfig[] {
                ZmuxConfig.builder().multipath(MultipathConfig.builder().steadyAttachments(2).build()).build(),
                ZmuxConfig.builder().multipath(MultipathConfig.builder().resumeTimeout(Duration.ofSeconds(5)).build()).build(),
                ZmuxConfig.builder().multipath(MultipathConfig.builder().steadyAttachments(2).pipeAuth(PipeAuth.builder().endToEnd(true).build()).build()).build()}) {
            var c = counting();
            var e = assertThrows(IllegalArgumentException.class, () -> Zmux.start(c.io, Role.CLIENT, cfg));
            assertTrue(e.getMessage().contains("secret source"), e.getMessage());
            c.closedUnwritten();
        }
    }

    @Test void aServerOrPeerWithoutAListenerRejectsJoinsAndResume() throws Exception {
        var multipath = ZmuxConfig.builder()
                .multipath(MultipathConfig.builder().steadyAttachments(2).pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build()).build();
        var resume = ZmuxConfig.builder()
                .multipath(MultipathConfig.builder().resumeTimeout(Duration.ofSeconds(5)).pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build()).build();
        for (Role role : new Role[] {Role.SERVER, Role.AUTO}) {
            for (ZmuxConfig cfg : new ZmuxConfig[] {multipath, resume}) {
                var c = counting();
                assertThrows(IllegalArgumentException.class, () -> Zmux.start(c.io, role, cfg));
                c.closedUnwritten();
            }
        }
    }

    @Test void valuesOutOfRangeAreErrorsNeverCorrected() {
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().multipath(MultipathConfig.builder().resumeTimeout(Duration.ZERO).build()), "resume off is not calling it");
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().multipath(MultipathConfig.builder().resumeTimeout(Duration.ofNanos(-1)).build()));
        assertEquals(2, ZmuxConfig.builder()
                .multipath(MultipathConfig.builder().resumeTimeout(Duration.ofMillis(1).plusNanos(1)).pipeAuth(PipeAuth.builder().psk(PSK).build()).build()).build()
                .toCore(io.zmux.internal.core.CoreConfig.Role.INITIATOR, io.zmux.internal.core.CoreConfig.Role.INITIATOR).local().resumeGraceMillis,
                "a fraction of a millisecond is rounded up on the wire");
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().multipath(MultipathConfig.builder().joinEarlyHello(0).build()), "0 is not off");
        assertEquals(java.util.OptionalInt.empty(), ZmuxConfig.builder().multipath(MultipathConfig.builder().noJoinEarlyHello().build()).build().multipath().joinEarlyHello(), "off");
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().timeouts(Timeouts.builder().joinTimeout(Duration.ZERO).build()));
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().timeouts(Timeouts.builder().joinTimeout(Duration.ofSeconds(-1)).build()));
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().timeouts(Timeouts.builder().joinTimeout(Duration.ofSeconds(61)).build()));
        assertThrows(IllegalArgumentException.class, () -> CapacityLimits.defaults().withSteadyAttachments(Integer.MAX_VALUE).withJoinHeadroom(1));
        assertEquals(12, CapacityLimits.defaults().withSteadyAttachments(4).attachmentLimit());
        assertThrows(IllegalArgumentException.class,
                () -> Backoff.defaults().withRange(Duration.ofSeconds(2), Duration.ofSeconds(1)).withJitter(0));
        assertEquals(OptionalLong.empty(), ZmuxConfig.defaults().maxIncomingUniStreams(), "unset: staged credit");
        assertEquals(OptionalLong.of(0), ZmuxConfig.builder().maxIncomingUniStreams(0).build().maxIncomingUniStreams(), "none");
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().maxIncomingUniStreams(-1));
        assertEquals(ZmuxConfig.DEFAULT_MAX_LANES, ZmuxConfig.defaults().multipath().maxLanes());
        assertEquals(16382, Zmux.DEFAULT_MAX_RECORD_SIZE);
    }

    @Test void theJoinTimeoutBoundsAJoinWhileTheHandshakeHasNone() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var clock = new ManualClock();
            var limit = Duration.ofMillis(400);
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .timeouts(Timeouts.builder().joinTimeout(limit).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(3).pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build())
                    .scheduling(Scheduling.builder().noProbation().build()).build();
            var f = new SessionTestSupport.Fixture(cfg);
            try {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var held = new CompletableFuture<Runnable>();
                f.listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("late-confirm")));
                var joining = new java.util.concurrent.FutureTask<>(() -> f.client.addPipe(
                        PipeIo.of(pair[0].reader(), new SessionTestSupport.LateConfirm(pair[0].writer(), held::complete)), PipeOptions.defaults()));
                Thread.ofVirtual().start(joining);
                held.get(30, TimeUnit.SECONDS);
                clock.advance(limit.minusNanos(1));
                for (int i = 0; i < 2; i++) loops.next().advanceTimersForTests(0).get(); // a turn of each loop
                assertFalse(joining.isDone(), "the join still has time");
                clock.advance(Duration.ofNanos(1));
                var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> joining.get(30, TimeUnit.SECONDS));
                assertInstanceOf(SocketTimeoutException.class, failure.getCause());
            } finally { f.close(clock); }
        }
    }

    @Test void aFailingRecordPolicyClosesTheJoinsCarrier() throws Exception {
        var logger = new CapturingLogger();
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).multipath(MultipathConfig.builder().steadyAttachments(3).pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build()).scheduling(Scheduling.builder().noProbation().build()).security(SecurityConfig.builder().recordPolicy(c -> { throw new IllegalStateException("policy failed"); }).build()).hooks(Hooks.builder().logger(logger).build()).build();
            try (var f = new SessionTestSupport.Fixture(cfg)) {
                var c = counting();
                var e = assertThrows(java.io.IOException.class, () -> f.client.addPipe(c.io, PipeOptions.defaults()));
                assertInstanceOf(IllegalStateException.class, e.getCause());
                c.closedUnwritten();
                assertTrue(logger.has("record policy"));
            }
        }
    }

    @Test void joinPendingNamesWhatIsMissing() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            record Case(PipeAuth auth, boolean endToEnd, boolean psk, String text) {}
            for (Case k : new Case[] {
                    new Case(PipeAuth.builder().psk(PSK).build(), true, false, "end-to-end declaration"),
                    new Case(PipeAuth.builder().deferredPsk(true).endToEnd(true).build(), false, true, "deferred PSK"),
                    new Case(PipeAuth.builder().deferredPsk(true).build(), true, true, "and the deferred PSK")}) {
                var cfg = ZmuxConfig.builder()
                        .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                        .multipath(MultipathConfig.builder().steadyAttachments(3).pipeAuth(k.auth()).build()).build();
                try (var f = new SessionTestSupport.Fixture(cfg)) {
                    var c = counting();
                    var e = assertThrows(JoinPendingException.class, () -> f.client.addPipe(c.io, PipeOptions.defaults()));
                    assertEquals(k.endToEnd(), e.isEndToEndMissing());
                    assertEquals(k.psk(), e.isPskMissing());
                    assertTrue(e.getMessage().contains(k.text()), e.getMessage());
                    c.closedUnwritten();
                }
            }
        }
    }

    @Test void resumeFailedPreservesReasonAndOrigin() {
        for (boolean remote : new boolean[]{false, true}) {
            var core = io.zmux.internal.core.SessionError.transport(
                    io.zmux.internal.wire.TransportError.RESUME_FAILED, 0, "replay unavailable", "", remote);
            var closed = assertInstanceOf(SessionClosedException.class,
                    Errors.io(io.zmux.internal.core.CoreException.session(core)));
            var error = assertInstanceOf(SessionError.ResumeFailed.class, closed.error());
            assertEquals("replay unavailable", error.reason());
            assertEquals(remote, error.remote());
            assertTrue(closed.getMessage().contains(error.reason()));
        }
    }

    @Test void theLastPipeErrorIsTheCauseOfAResumeTimeoutOrLostPipes() {
        var last = new java.io.IOException("refused");
        assertSame(last, new SessionClosedException(new SessionError.ResumeTimeout(last)).getCause());
        assertSame(last, new SessionClosedException(new SessionError.PipesLost(last)).getCause());
        assertNull(new SessionClosedException(new SessionError.ResumeFailed(true)).getCause());
    }

    private static ZmuxConfig.Builder resuming(EventLoops loops, CapturingLogger logger) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                .multipath(MultipathConfig.builder().steadyAttachments(2)
                        .pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).resumeTimeout(Duration.ofSeconds(20)).build())
                .scheduling(Scheduling.builder().noProbation().build())
                .hooks(Hooks.builder().logger(logger).build());
    }

    /** Both ends of a resumable session whose client has a listener too, so that either can rejoin. */
    private record Rejoinable(ZmuxListener serverListener, ZmuxListener clientListener, ZmuxSession client, ZmuxSession server)
            implements AutoCloseable {
        static Rejoinable open(ZmuxConfig server, ZmuxConfig client) throws Exception {
            var sl = Zmux.listener(ListenerConfig.of(server));
            var cl = Zmux.listener(ListenerConfig.of(client));
            var io = MemoryPipe.pair(Framing.BYTE_STREAM);
            sl.adapter().handle(io[1], JoinHint.inBand(TestAddr.peer("bootstrap")));
            var c = cl.start(io[0], Role.CLIENT);
            return new Rejoinable(sl, cl, c, sl.accept(Duration.ofSeconds(5)));
        }

        @Override public void close() throws IOException {
            client.close();
            server.close();
            clientListener.close();
            serverListener.close();
        }
    }

    @Test void aSuspensionWithoutAControllerIsReportedAtBothEnds() throws Exception {
        var clientLog = new CapturingLogger();
        var serverLog = new CapturingLogger();
        try (EventLoops loops = EventLoops.create(2);
             var r = Rejoinable.open(resuming(loops, serverLog).build(), resuming(loops, clientLog).build())) {
            var open = r.client().openBi(Preamble.EMPTY);
            open.write(new byte[] {1});
            r.client().pipes().getFirst().abort();
            RelayTest.event(r.client(), SessionEvent.SessionSuspended.class, e -> true);
            RelayTest.event(r.client(), SessionEvent.ResumeUnattended.class, e -> true);
            RelayTest.event(r.server(), SessionEvent.ResumeUnattended.class, e -> true);
            assertTrue(clientLog.has("no session controller"));
            assertTrue(clientLog.has("the last of a direction, while streams are open"));
            assertTrue(serverLog.has("no session controller"));
        }
    }

    /** A stream with no identifier yet (nothing sent) is open too: removing the last pipe strands it. */
    @Test void removingTheLastPipeWarnsOfAStreamNotYetSent() throws Exception {
        var clientLog = new CapturingLogger();
        try (EventLoops loops = EventLoops.create(2);
             var r = Rejoinable.open(resuming(loops, new CapturingLogger()).build(), resuming(loops, clientLog).build());
             var unused = r.client().openBi(Preamble.EMPTY)) {
            r.client().pipes().getFirst().abort();
            assertTrue(clientLog.has("the last of a direction, while streams are open"));
        }
    }

    @Test void closeAfterFinishEndsTheStreamCleanly() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var p = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var s = p.client().openBi(Preamble.EMPTY);
            s.write(new byte[] {1, 2, 3});
            s.finish();
            try (var accepted = p.server().acceptBi(Duration.ofSeconds(5))) {
                accepted.write(new byte[] {9});
                accepted.finish();
                assertArrayEquals(new byte[] {9}, SessionTest.readAll(s));
                s.close();
                assertArrayEquals(new byte[] {1, 2, 3}, SessionTest.readAll(accepted), "a FIN, no reset");
            }
        }
    }
}
