package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeChannel;
import io.zmux.carrier.PipeIo;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The inbound transform and the admission value, the silence towards an unknown
 * locator, the write overhead hint and the pipe loss statistics.
 */
@Timeout(60)
class InboundTransformTest {
    static ZmuxConfig.Builder builder(EventLoops loops) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                .scheduling(Scheduling.builder().noProbation().build());
    }

    static ZmuxConfig config(EventLoops loops) { return builder(loops).build(); }

    static byte[] readAll(ZmuxReceiveStream s) throws Exception { return SessionTest.readAll(s); }

    static Admission valued(Object value) {
        return Admission.builder(0, Admission.Decider.immediate((info, prefix) -> Admission.Decision.accept(0, value))).build();
    }

    /** A carrier whose sending half counts its writes and reports a retransmission count. */

    @Test void theTransformSeesTheAdmissionValueAndItsLayerCarriesTheSession() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var seen = new LinkedBlockingQueue<InboundTransform.Context>();
            // A layer over the carrier: PipeChannel down, PipeChannel.pipe up, one write each.
            InboundTransform t = (carrier, ctx) -> {
                seen.add(ctx);
                var ch = PipeChannel.of(carrier);
                return CompletableFuture.completedFuture(PipeChannel.pipe(ch, ch, carrier.framing(), 16384).withCapabilities(caps -> caps.writeOverhead(29)));
            };
            var shaped = new LinkedBlockingQueue<io.zmux.shaping.ShapedPipe>();
            var cfg = config(loops);
            var serverCfg = builder(loops).shaping(ShapingConfig.builder().shaper(p -> { shaped.add(p); return null; }).build()).build();
            var lc = ListenerConfig.builder().session(serverCfg).admission(valued("tenant-7")).inboundTransform(t).build();
            try (var l = Zmux.listener(lc)) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("c")).withRequest(RequestHead.NONE));
                try (var c = Zmux.start(boot[0], Role.CLIENT, cfg); var s = l.accept(Duration.ofSeconds(5))) {
                    var ctx = seen.poll(5, TimeUnit.SECONDS);
                    assertEquals(Optional.of("tenant-7"), ctx.admitted());
                    assertEquals(Optional.of("tenant-7"), s.admitted());
                    assertEquals(Optional.empty(), c.admitted(), "the dialing side has none");
                    var st = c.openBi(Preamble.EMPTY);
                    st.write("hello".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    st.finish();
                    var in = s.acceptBi();
                    assertArrayEquals("hello".getBytes(java.nio.charset.StandardCharsets.UTF_8), readAll(in));
                    var p = shaped.poll(5, TimeUnit.SECONDS);
                    assertNotNull(p);
                    assertEquals(29, p.writeOverhead(), "the transform's overhead reaches the shaper factory");
                    // A join carries its own value; zmux does not compare it with the session's.
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    l.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("c")));
                    c.addPipe(pair[0], PipeOptions.builder().noProbation().build());
                    ListenerEntryTest.await(() -> l.stats().joins() == 1);
                    assertEquals(Optional.of("tenant-7"), seen.poll(5, TimeUnit.SECONDS).admitted());
                    ListenerEntryTest.await(() -> s.pipes().size() >= 2);
                    ZmuxPipe joined = s.pipes().stream().filter(x -> x.id().value() != 0).findFirst().orElseThrow();
                    assertEquals(Optional.of("tenant-7"), joined.admitted());
                    assertEquals(Optional.of("tenant-7"), s.pipes().stream().filter(x -> x.id().value() == 0).findFirst().orElseThrow().admitted());
                }
            }
        }
    }

    @Test void aFailingTransformClosesTheCarrierAsASetupFailure() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            InboundTransform t = (carrier, ctx) -> CompletableFuture.failedFuture(new java.io.IOException("no"));
            try (var l = Zmux.listener(ListenerConfig.builder().session(config(loops)).inboundTransform(t).build())) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                var ended = ListenerEntryTest.watchEnd(boot[0]);
                l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("c")));
                ended.get(5, TimeUnit.SECONDS);
                ListenerEntryTest.await(() -> l.stats().setupFailures() == 1);
                assertEquals(0, l.stats().sessions());
            }
        }
    }

    @Test void aTransformThatChangesTheFramingOrNeverCompletesIsRefused() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var clock = new ManualClock();
            var bound = Duration.ofMillis(300);
            var cfg = builder(loops).runtime(RuntimeConfig.builder().clockDomain(clock.domain()).build()).build();
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            var cancelled = new CompletableFuture<Void>();
            InboundTransform t = (carrier, ctx) -> {
                if (calls.incrementAndGet() == 1) return CompletableFuture.completedFuture(carrier.withFraming(Framing.MESSAGES));
                var never = new CompletableFuture<PipeIo>();
                never.whenComplete((v, e) -> { if (never.isCancelled()) cancelled.complete(null); });
                return never;
            };
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().firstRecordTimeout(bound).build()).inboundTransform(t).build())) {
                for (int i = 0; i < 2; i++) {
                    var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var ended = ListenerEntryTest.watchEnd(boot[0]);
                    l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("c")));
                    if (i == 1) {
                        ListenerEntryTest.await(() -> calls.get() == 2);
                        clock.advance(bound);
                    }
                    ended.get(5, TimeUnit.SECONDS);
                }
                cancelled.get(5, TimeUnit.SECONDS);
                ListenerEntryTest.await(() -> l.stats().setupFailures() == 1 && l.stats().timedOut() == 1);
            }
        }
    }

    @Test void theTransformRunsOnceOnAPairedSplitBootstrap() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var hints = new LinkedBlockingQueue<JoinHint>();
            InboundTransform t = (carrier, ctx) -> { hints.add(ctx.hint()); return CompletableFuture.completedFuture(carrier); };
            var cfg = config(loops);
            // Each half's value names the half: the halves are admitted on their own loops, in no set order.
            var upPeer = TestAddr.peer("up");
            var downPeer = TestAddr.peer("down");
            var adm = Admission.builder(0, Admission.Decider.immediate((info, prefix) ->
                    Admission.Decision.accept(0, info.peer().equals(upPeer) ? "half-up" : "half-down"))).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).admission(adm).inboundTransform(t).build())) {
                var up = MemoryPipe.pair(Framing.BYTE_STREAM);
                var down = MemoryPipe.pair(Framing.BYTE_STREAM);
                String token = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[16]);
                // The downlink first: the session's value is still the uplink's.
                l.adapter().handle(PipeIo.of(PipeIo.NO_READER, down[1].writer()), JoinHint.pair(token, false, downPeer));
                l.adapter().handle(PipeIo.of(up[1].reader(), PipeIo.NO_WRITER), JoinHint.pair(token, true, upPeer));
                var client = PipeIo.split(PipeIo.of(PipeIo.NO_READER, up[0].writer()),
                        PipeIo.of(down[0].reader(), PipeIo.NO_WRITER));
                try (var unused = Zmux.start(client, Role.CLIENT, cfg); var s = l.accept(Duration.ofSeconds(5))) {
                    assertEquals(1, hints.size());
                    var hint = hints.peek();
                    assertTrue(hint.uplink(), "the transform sees the uplink's hint");
                    assertEquals(upPeer, hint.peer());
                    assertEquals(Optional.of("half-up"), s.admitted());
                }
            }
        }
    }

    @Test void anUnknownLocatorGetsNoAnswerAndFailsOnlyThatJoin() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = config(loops);
            try (var home = Zmux.listener(ListenerConfig.of(cfg)); var other = Zmux.listener(ListenerConfig.of(cfg))) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                home.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("c")));
                try (var c = Zmux.start(boot[0], Role.CLIENT, cfg); var unused = home.accept(Duration.ofSeconds(5))) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    other.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("c")));
                    assertThrows(Exception.class, () -> c.addPipe(pair[0], PipeOptions.builder().noProbation().build()));
                    ListenerEntryTest.await(() -> other.stats().rejected() == 1);
                    assertNotNull(c.info(), "the session lives on");
                }
            }
        }
    }

    @Test void pipeStatsReportLossAndUnknownCarrierCounts() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = config(loops);
            try (var l = Zmux.listener(ListenerConfig.of(cfg))) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("c")));
                try (var c = Zmux.start(boot[0].withCarrierConn(new Object()), Role.CLIENT, cfg); var s = l.accept(Duration.ofSeconds(5))) {
                    var st = c.openBi(Preamble.EMPTY);
                    st.write(new byte[1000]);
                    st.finish();
                    readAll(s.acceptBi());
                    ListenerEntryTest.await(() -> c.observation().pipeStats().getFirst().carrierSample().isPresent());
                    var p = c.observation().pipeStats().getFirst();
                    CarrierSample sample = p.carrierSample().orElseThrow();
                    assertEquals(CarrierSource.UNKNOWN, sample.source());
                    assertEquals(Direction.OUTBOUND, sample.direction());
                    assertTrue(sample.counts().isEmpty());
                    assertTrue(s.observation().pipeStats().getFirst().carrierSample().isEmpty(), "the connection is unidentified");
                    assertEquals(OptionalLong.of(0), p.bytesLost(), "nothing lost before a failure");
                    assertEquals(OptionalLong.of(0), p.recordsLost());
                }
            }
        }
    }

    @Test void theWriteOverheadIsBounded() {
        var io = MemoryPipe.pair(Framing.BYTE_STREAM)[0];
        assertEquals(65535, io.withCapabilities(caps -> caps.writeOverhead(65535)).capabilities().writeOverhead());
        assertThrows(IllegalArgumentException.class, () -> io.withCapabilities(caps -> caps.writeOverhead(-1)));
        assertThrows(IllegalArgumentException.class, () -> io.withCapabilities(caps -> caps.writeOverhead(65536)));
    }

    @Test void theLocatorKeepsEightRandomBytesAfterTheLongestInstanceId() {
        assertTrue(16 - ListenerConfig.MAX_INSTANCE_ID >= 8);
    }

    @Test void aMessageChannelWritesOneMessagePerWrite() throws Exception {
        var pair = MemoryPipe.pair(Framing.MESSAGES);
        try (var a = PipeChannel.of(pair[0]); var b = PipeChannel.of(pair[1])) {
            // A write completes once the reader released it: written from another thread.
            var writer = CompletableFuture.runAsync(() -> {
                try { a.write(ByteBuffer.wrap(new byte[] {1, 2, 3})); a.write(ByteBuffer.wrap(new byte[] {4})); a.shutdownOutput(); }
                catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
            }, r -> Thread.ofVirtual().start(r));
            var got = ByteBuffer.allocate(2);
            assertEquals(2, b.read(got));
            got.clear();
            assertEquals(1, b.read(got), "the rest of the first message");
            got.clear();
            assertEquals(1, b.read(got));
            assertEquals(4, got.get(0));
            writer.get(5, TimeUnit.SECONDS);
            assertEquals(-1, b.read(got.clear()));
        }
    }
}
