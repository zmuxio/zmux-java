package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The listener's one entry: the carrier's source and peer, the
 * source slot before the outer handshake, asynchronous decisions bounded by the peek timeout and
 * cancelled on close, the admission counts, the preamble bound, and the graceful shutdown.
 */
@Timeout(60)
class ListenerEntryTest {
    static ZmuxConfig config(EventLoops loops) {
        return config(loops, ClockDomain.system());
    }

    static ZmuxConfig config(EventLoops loops, ClockDomain clock) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock).build())
                .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                .scheduling(Scheduling.builder().noProbation().build()).build();
    }

    static InetSocketAddress ip(String literal, int port) {
        return new InetSocketAddress(java.net.InetAddress.ofLiteral(literal), port);
    }

    /** Ends when the listener closes the carrier's other side. */
    static CompletableFuture<Void> watchEnd(PipeIo io) {
        var ended = new CompletableFuture<Void>();
        io.reader().start(new PipeReader.Sink() {
            @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) { Runnable release = () -> { chunk.close(); consumed.run(); }; release.run(); }
            @Override public void onEnd() { ended.complete(null); }
            @Override public void onError(Throwable cause) { ended.complete(null); }
        });
        return ended;
    }

    static void await(java.util.function.BooleanSupplier c) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!c.getAsBoolean()) {
            if (System.nanoTime() > end) fail("condition not met");
            Thread.sleep(10);
        }
    }

    @Test void theHostsSourceAndThePeerReachTheDecisionAndKeyTheSlots() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var seen = new LinkedBlockingQueue<Admission.CarrierInfo>();
            var lc = ListenerConfig.builder().session(config(loops)).limits(ListenerLimits.builder().maxPendingPerSource(2).build())
                    .admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> { seen.add(info); return Admission.Decision.accept(0); })).build())
                    .build();
            try (var l = Zmux.listener(lc)) {
                var peer = ip("192.0.2.9", 4000);
                var source = ip("2001:db8:1:2::7", 5000);
                var one = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(one[1], JoinHint.inBand(peer).withSource(source));
                var info = seen.poll(5, TimeUnit.SECONDS);
                assertEquals(source, info.source());
                assertEquals(peer, info.peer());
                // Fill the other slot of the same /64 under another address and port.
                var held = l.adapter().reserve(ip("2001:db8:1:2::8", 2), null);
                assertNotNull(held);
                var two = MemoryPipe.pair(Framing.BYTE_STREAM);
                var refused = l.adapter().handle(two[1], JoinHint.inBand(peer).withSource(ip("2001:db8:1:2::99", 1)));
                try { assertFalse(refused.taken().toCompletableFuture().get(5, TimeUnit.SECONDS)); }
                finally { held.release(); }
                assertEquals(1, l.stats().refused());
                assertTrue(seen.isEmpty(), "refused at its slot, before a decision");
                // Without a source the peer is the source.
                var three = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(three[1], JoinHint.inBand(ip("198.51.100.1", 1)));
                info = seen.poll(5, TimeUnit.SECONDS);
                assertEquals(info.peer(), info.source());
                assertEquals(l.adapter().stallDuration(ip("2001:db8:1:2::1", 0)), l.adapter().stallDuration(ip("2001:db8:1:2::2", 9)));
            }
        }
    }

    @Test void aDecisionMayCompleteLaterAndIsCancelledAtThePeekDeadline() throws Exception {
        var clock = new ManualClock();
        var peek = Duration.ofMillis(800);
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = config(loops);
            var later = new AtomicReference<CompletableFuture<Admission.Decision>>();
            var deadlines = new LinkedBlockingQueue<Admission.Deadline>();
            var lc = ListenerConfig.builder().session(config(loops, clock.domain()))
                    .admission(Admission.builder(0, (info, prefix, deadline) -> {
                        var f = new CompletableFuture<Admission.Decision>();
                        later.set(f);
                        deadlines.add(deadline); // after the set: the test reads later once it sees the deadline
                        return f;
                    }).peekTimeout(peek).build()).build();
            try (var l = Zmux.listener(lc)) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                var handled = l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("a")));
                Admission.Deadline d = deadlines.poll(5, TimeUnit.SECONDS);
                assertFalse(d.expired());
                assertEquals(peek, d.remaining());
                clock.advance(peek.minusNanos(1));
                assertFalse(d.expired());
                later.get().complete(Admission.Decision.accept(0)); // off the loop, later
                try (var _ = Zmux.start(boot[0], Role.CLIENT, cfg); var s = l.accept(Duration.ofSeconds(5))) {
                    assertNotNull(s);
                    assertEquals(AdmissionVerdict.ACCEPT, handled.verdict().toCompletableFuture().get(5, TimeUnit.SECONDS));
                }
                // A decision past the deadline: cancelled, the carrier closed.
                var slow = MemoryPipe.pair(Framing.BYTE_STREAM);
                var ended = watchEnd(slow[0]);
                l.adapter().handle(slow[1], JoinHint.inBand(TestAddr.peer("b")));
                assertNotNull(deadlines.poll(5, TimeUnit.SECONDS), "the slow decision was given its deadline");
                var pending = later.get();
                clock.advance(peek);
                ended.get(5, TimeUnit.SECONDS);
                await(pending::isCancelled); // the cancel and the close both happen, in no promised order
                var a = l.stats().admission();
                assertEquals(1, a.accepted());
                assertEquals(1, a.peekTimedOut());
            }
        }
    }

    @Test void closingTheListenerCancelsTheDecisionsUnderWay() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var pending = new LinkedBlockingQueue<CompletableFuture<Admission.Decision>>();
            var lc = ListenerConfig.builder().session(config(loops))
                    .admission(Admission.builder(0, (info, prefix, deadline) -> {
                        var f = new CompletableFuture<Admission.Decision>();
                        pending.add(f);
                        return f;
                    }).peekTimeout(Duration.ofSeconds(30)).build()).build();
            var l = Zmux.listener(lc);
            var p = MemoryPipe.pair(Framing.BYTE_STREAM);
            var ended = watchEnd(p[0]);
            l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("a")));
            var f = pending.poll(5, TimeUnit.SECONDS);
            l.close();
            ended.get(5, TimeUnit.SECONDS);
            assertThrows(java.util.concurrent.CancellationException.class, () -> f.get(3, TimeUnit.SECONDS));
            assertEquals(new AdmissionStats(0, 0, 0, 0, 1, 0, 0, 0, 0), l.stats().admission());
        }
    }

    @Test void aCloseWhileTheDeciderDecidesStillCancelsTheDecision() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var inDecider = new java.util.concurrent.CountDownLatch(1);
            var closeDone = new java.util.concurrent.CountDownLatch(1);
            var pending = new LinkedBlockingQueue<CompletableFuture<Admission.Decision>>();
            var lc = ListenerConfig.builder().session(config(loops))
                    .admission(Admission.builder(0, (info, prefix, deadline) -> {
                        var f = new CompletableFuture<Admission.Decision>();
                        pending.add(f);
                        inDecider.countDown();
                        // The close runs while the decider has not returned its stage yet.
                        try {
                            assertTrue(closeDone.await(5, TimeUnit.SECONDS), "the listener must close before the decider returns");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        return f;
                    }).peekTimeout(Duration.ofSeconds(30)).build()).build();
            var l = Zmux.listener(lc);
            var p = MemoryPipe.pair(Framing.BYTE_STREAM);
            var ended = watchEnd(p[0]);
            l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("a")));
            assertTrue(inDecider.await(5, TimeUnit.SECONDS));
            l.close();
            closeDone.countDown();
            ended.get(5, TimeUnit.SECONDS);
            await(() -> pending.peek().isCancelled());
            assertEquals(new AdmissionStats(0, 0, 0, 0, 1, 0, 0, 0, 0), l.stats().admission());
        }
    }

    @Test void everyVerdictCountsOnceInItsOwnFieldAndNotAsARejection() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var next = new AtomicReference<Admission.Decision>();
            var lc = ListenerConfig.builder().session(config(loops)).limits(ListenerLimits.builder().maxPendingPerSource(3).build())
                    .admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> {
                        var d = next.get();
                        if (d == null) throw new IllegalStateException("decider failure");
                        return d;
                    })).stall(Duration.ofSeconds(20), Duration.ofSeconds(20)).build())
                    .fallback(t -> java.util.concurrent.CompletableFuture.completedFuture(null)).build();
            try (var l = Zmux.listener(lc)) {
                java.util.function.Function<Admission.Decision, io.zmux.adapter.Handled> carrier = d -> {
                    next.set(d);
                    var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var h = l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("s")));
                    try { h.verdict().toCompletableFuture().get(5, TimeUnit.SECONDS); } catch (Exception e) { throw new AssertionError(e); }
                    return h;
                };
                assertEquals(AdmissionVerdict.CLOSE, carrier.apply(Admission.Decision.CLOSE).verdict().toCompletableFuture().join());
                assertEquals(AdmissionVerdict.CLOSE, carrier.apply(null).verdict().toCompletableFuture().join()); // a decider that throws closes
                assertEquals(AdmissionVerdict.CLOSE, carrier.apply(Admission.Decision.accept(5)).verdict().toCompletableFuture().join()); // a skip outside the prefix closes
                var fallback = carrier.apply(Admission.Decision.FALLBACK.withVariant("host"));
                assertEquals(AdmissionVerdict.FALLBACK, fallback.verdict().join());
                fallback.awaitSetup();
                assertEquals(java.util.List.of(new Admission.VariantStat("host", 0, 1, 0, 0, 0)), l.variantStats());
                var takeover = carrier.apply(Admission.Decision.takeover(null).withVariant("host"));
                assertEquals(AdmissionVerdict.TAKEOVER, takeover.verdict().join());
                takeover.awaitSetup();
                assertEquals(java.util.List.of(new Admission.VariantStat("host", 0, 1, 1, 0, 0)), l.variantStats());
                assertEquals(AdmissionVerdict.STALL, carrier.apply(Admission.Decision.STALL.withVariant("host")).verdict().toCompletableFuture().join());
                assertEquals(AdmissionVerdict.STALL, carrier.apply(Admission.Decision.STALL.withVariant("host")).verdict().toCompletableFuture().join());
                // Two stalls hold two of the source's three slots: a third stall is closed at once.
                assertEquals(AdmissionVerdict.CLOSE, carrier.apply(Admission.Decision.STALL.withVariant("host")).verdict().toCompletableFuture().join());
                await(() -> l.stats().admission().stallOverflow() == 1);
                assertEquals(java.util.List.of(new Admission.VariantStat("host", 0, 1, 1, 3, 0)), l.variantStats());
                assertEquals(new AdmissionStats(0, 1, 1, 2, 3, 1, 0, 0, 0), l.stats().admission());
                assertEquals(0, l.stats().rejected(), "an admission's decision is not a rejection");
            }
        }
    }

    @Test void theSourceSlotComesBeforeTheTlsHandshakeAndAFailedHandshakeCountsOnce() throws Exception {
        var clock = new ManualClock();
        var handshake = Duration.ofMillis(800);
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            for (boolean admission : new boolean[] {true, false}) {
                var b = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(handshake).maxPendingPerSource(2).build()).tls(TlsOptions.server(TestTls.server()));
                if (admission) b.admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> Admission.Decision.accept(0))).build());
                try (var l = Zmux.listener(b.build()).serve(new InetSocketAddress("127.0.0.1", 0));
                     var _ = new Socket("127.0.0.1", l.localAddress().getPort());
                     var _ = new Socket("127.0.0.1", l.localAddress().getPort())) {
                    await(() -> l.stats().peakPending() == 2);
                    try (var second = new Socket("127.0.0.1", l.localAddress().getPort())) {
                        second.setSoTimeout(3000);
                        InputStream in = second.getInputStream();
                        assertEquals(-1, in.read(), "both source slots are taken before the handshake");
                    }
                    // Over the source's pending limit: the reject policy, which cannot stall it without a slot.
                    await(() -> l.stats().rejected() == 1);
                    // The silent carriers' handshakes time out.
                    clock.advance(handshake);
                    await(() -> admission ? l.stats().admission().handshakeFailed() == 2 : l.stats().timedOut() == 2);
                    assertEquals(0, l.stats().setupFailures());
                    assertEquals(admission ? 0 : 2, l.stats().timedOut());
                    assertEquals(admission ? 2 : 0, l.stats().admission().handshakeFailed());
                }
            }
        }
    }

    @Test void anOversizedPreambleIsRefusedWhenOpened() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var p = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            assertThrows(PreambleTooLargeException.class, () -> p.client().openBi(Preamble.builder().openInfo(new byte[5000]).build()));
            try (var s = p.client().openBi(Preamble.builder().openInfo(new byte[100]).build())) {
                s.write(new byte[] {1});
                s.finish();
                try (var in = p.server().acceptBi(Duration.ofSeconds(5))) {
                    assertEquals(0, in.pinId(), "the refused open took no stream");
                    assertEquals(100, in.preamble().openInfo().length);
                }
            }
        }
    }

    @Test void aShutdownTakesNoNewSessionButJoinsUntilItsSessionsEnd() throws Exception {
        // HS-31.
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = config(loops);
            var l = Zmux.listener(ListenerConfig.of(cfg));
            var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
            l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("c")));
            var client = Zmux.start(boot[0], Role.CLIENT, cfg);
            var server = l.accept(Duration.ofSeconds(5));
            // An open stream keeps the session running through its shutdown.
            var open = client.openBi(Preamble.EMPTY);
            open.write(new byte[] {1});
            var held = server.acceptBi(Duration.ofSeconds(5));
            var done = l.shutdownAsync(0, "");
            assertThrows(ListenerClosedException.class, () -> l.accept(Duration.ofMillis(10)));
            // A new session is refused.
            var fresh = MemoryPipe.pair(Framing.BYTE_STREAM);
            long refused = l.stats().refused();
            l.adapter().handle(fresh[1], JoinHint.inBand(TestAddr.peer("d")));
            var connecting = CompletableFuture.supplyAsync(() -> {
                try { return Zmux.start(fresh[0], Role.CLIENT, cfg); } catch (Exception e) { return null; }
            }, r -> Thread.ofVirtual().start(r));
            await(() -> l.stats().refused() == refused + 1);
            // The live session still joins a pipe.
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            l.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("c")));
            client.addPipe(pair[0], PipeOptions.builder().noProbation().build());
            await(() -> l.stats().joins() == 1);
            assertFalse(done.isDone(), "open while its session lives");
            assertFalse(l.isClosed());
            open.close(); held.close();
            client.close(); server.close(); client.awaitClosed(); server.awaitClosed();
            done.get(5, TimeUnit.SECONDS);
            assertTrue(l.isClosed());
            var late = MemoryPipe.pair(Framing.BYTE_STREAM);
            assertFalse(l.adapter().handle(late[1], JoinHint.inBand(TestAddr.peer("c"))).taken().toCompletableFuture().get(5, TimeUnit.SECONDS));
            var c = connecting.get(10, TimeUnit.SECONDS);
            if (c != null) c.close();
        }
    }
}
