package io.zmux;

import io.zmux.control.CarrierCache;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.shaping.ShapingLimits;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The carrier hooks and session settings, over the public API. */
@Timeout(30)
class CarrierHooksTest {
    private static final byte[] PSK = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);
    private static final Duration WAIT = Duration.ofSeconds(5);

    private static String resource(String name) throws IOException {
        try (var in = CarrierHooksTest.class.getResourceAsStream("/testdata/" + name)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static String str(io.zmux.internal.json.SnapshotJson.Obj o, String k) { return ((io.zmux.internal.json.SnapshotJson.Str) o.get(k)).value(); }
    private static long num(io.zmux.internal.json.SnapshotJson.Obj o, String k) { return ((io.zmux.internal.json.SnapshotJson.Int) o.get(k)).value(); }
    private static List<io.zmux.internal.json.SnapshotJson.Value> arr(io.zmux.internal.json.SnapshotJson.Obj o, String k) { return ((io.zmux.internal.json.SnapshotJson.Arr) o.get(k)).values(); }

    @Test void firstBytesVectors() throws Exception {
        var top = (io.zmux.internal.json.SnapshotJson.Obj) io.zmux.internal.json.SnapshotJson.parse(resource("firstbytes.json"));
        for (var v : arr(top, "vectors")) {
            var o = (io.zmux.internal.json.SnapshotJson.Obj) v;
            var got = FirstBytes.classify(HexFormat.of().parseHex(str(o, "hex")),
                    str(o, "framing").equals("records") ? Framing.MESSAGES : Framing.BYTE_STREAM);
            String want = str(o, "class");
            assertEquals(want, switch (got.kind()) { case NEED_MORE -> "need_more"; case RECORD -> "record"; case OTHER -> "other"; }, str(o, "note"));
            assertEquals(num(o, "need"), got.need(), str(o, "note"));
        }
    }

    private static final class SetClock extends Clock {
        volatile long ms;
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId z) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(ms); }
    }

    @Test void replayVectors() throws Exception {
        var top = (io.zmux.internal.json.SnapshotJson.Obj) io.zmux.internal.json.SnapshotJson.parse(resource("replay.json"));
        for (var v : arr(top, "cases")) {
            var o = (io.zmux.internal.json.SnapshotJson.Obj) v;
            var clock = new SetClock();
            long nb = num(o, "not_before_ms");
            var f = new ReplayFilter(Duration.ofMillis(num(o, "window_ms")), (int) num(o, "max"), nb == 0 ? null : Instant.ofEpochMilli(nb), clock);
            for (var sv : arr(o, "steps")) {
                var s = (io.zmux.internal.json.SnapshotJson.Obj) sv;
                clock.ms = num(s, "now_ms");
                var got = f.check(HexFormat.of().parseHex(str(s, "key_hex")), num(s, "t_ms"));
                assertEquals(str(s, "verdict"), got.name().toLowerCase(java.util.Locale.ROOT), str(o, "name"));
            }
        }
    }

    @Test void aConcurrentReplayClaimsOnlyOneSlot() throws Exception {
        var clock = new SetClock();
        clock.ms = 1_000;
        var filter = new ReplayFilter(Duration.ofMillis(100), 1, Instant.ofEpochMilli(900), clock);
        var same = new byte[] {1};
        var start = new java.util.concurrent.CyclicBarrier(2);
        try (var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            java.util.concurrent.Callable<ReplayVerdict> claim = () -> {
                start.await(5, java.util.concurrent.TimeUnit.SECONDS);
                return filter.check(same, 1_000);
            };
            var first = workers.submit(claim);
            var second = workers.submit(claim);
            assertEquals(java.util.Set.of(ReplayVerdict.FRESH, ReplayVerdict.SEEN), java.util.Set.copyOf(List.of(
                    first.get(5, java.util.concurrent.TimeUnit.SECONDS), second.get(5, java.util.concurrent.TimeUnit.SECONDS))));
        }
        assertEquals(ReplayVerdict.FULL, filter.check(new byte[] {2}, 1_000));
        clock.ms = 1_125;
        assertEquals(ReplayVerdict.OUTSIDE, filter.check(same, 1_000));
        assertEquals(ReplayVerdict.FRESH, filter.check(new byte[] {2}, 1_125));
    }

    @Test void cacheReportAndVariantsAreKeysOfTheirOwn() {
        var c = new CarrierCache();
        c.report("k", CarrierKind.WEBSOCKET, "x", CarrierCache.Outcome.REJECTED);
        assertTrue(c.backingOff("k", CarrierKind.WEBSOCKET, "x"));
        assertFalse(c.backingOff("k", CarrierKind.WEBSOCKET));
        assertEquals(c.config().backoff().max(), c.score("k", CarrierKind.WEBSOCKET, "x").nominalBackoff());
        c.report("k", CarrierKind.WEBSOCKET, "x", CarrierCache.Outcome.USABLE);
        assertFalse(c.usable("k", CarrierKind.WEBSOCKET, "x"));
        assertEquals(2, c.score("k", CarrierKind.WEBSOCKET, "x").attempts());
    }

    private record Pair(ZmuxSession client, ZmuxSession server, ZmuxListener listener) implements AutoCloseable {
        @Override public void close() throws IOException { client.close(); server.close(); listener.close(); }
    }

    private static Pair pair(EventLoops loops, PipeAuth clientM, PipeAuth serverM, java.util.function.UnaryOperator<PipeIo> side) throws IOException {
        var s = ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(serverM).build()).build();
        var c = ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(clientM).build()).build();
        var l = Zmux.listener(ListenerConfig.of(s));
        var p = MemoryPipe.pair(Framing.BYTE_STREAM);
        l.adapter().handle(side.apply(p[1]), JoinHint.inBand(TestAddr.peer("peer")));
        var client = Zmux.start(side.apply(p[0]), Role.CLIENT, c);
        var server = l.accept(WAIT);
        assertNotNull(server);
        return new Pair(client, server, l);
    }

    private static PipeAuth mp(PipeAuth a) { return a; }

    private static ZmuxPipe join(Pair p) throws IOException {
        var j = MemoryPipe.pair(Framing.BYTE_STREAM);
        p.listener.adapter().handle(j[1], JoinHint.inBand(TestAddr.peer("peer")));
        return p.client.addPipe(j[0], PipeOptions.defaults());
    }

    @Test void deferredPskOpensJoinsOnceSupplied() throws Exception {
        try (EventLoops loops = EventLoops.create(1);
             var p = pair(loops, mp(PipeAuth.builder().deferredPsk(true).endToEnd(true).build()), mp(PipeAuth.builder().deferredPsk(true).endToEnd(true).build()), x -> x)) {
            SessionTestSupport.await(p.client, () -> p.client.info().joinPending());
            assertThrows(JoinPendingException.class, () -> join(p));
            assertThrows(IllegalArgumentException.class, () -> p.client.security().setJoinSecret(new byte[4]));
            p.client.security().setJoinSecret(PSK);
            assertThrows(JoinSecretSetException.class, () -> p.client.security().setJoinSecret(PSK));
            var j = MemoryPipe.pair(Framing.BYTE_STREAM);
            p.listener.adapter().handle(j[1], JoinHint.inBand(TestAddr.peer("peer")));
            try (var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
                var pipe = workers.submit(() -> p.client.addPipe(j[0], PipeOptions.defaults()));
                SessionTestSupport.await(p.server, () -> p.server.stats().joinPending() == 1);
                assertFalse(pipe.isDone(), "the peer is still waiting for authorization to start");
                assertEquals(0, p.server.stats().joinAuthFailures());
                p.server.security().setJoinSecret(PSK);
                var attached = pipe.get(20, java.util.concurrent.TimeUnit.SECONDS);
                assertTrue(PeerAttachedTest.held(p.server, attached));
                assertFalse(p.server.info().joinPending());
            }
        }
    }

    private static PipeIo.Exporter counting(AtomicInteger reads, byte tag) {
        return (label, context, length) -> {
            reads.incrementAndGet();
            byte[] b = new byte[length];
            java.util.Arrays.fill(b, tag);
            return b;
        };
    }

    @Test void exporterIsReadLateAndOnce() throws Exception {
        var reads = new AtomicInteger();
        try (EventLoops loops = EventLoops.create(1);
             var p = pair(loops, mp(PipeAuth.builder().exporter(true).endToEnd(true).build()), mp(PipeAuth.builder().exporter(true).endToEnd(true).build()), x -> x.withCapabilities(caps -> caps.exporter(counting(reads, (byte) 7))))) {
            assertEquals(2, reads.get(), "each session reads its exporter once, at the peer's parameters");
            assertArrayEquals(new byte[] {7, 7, 7}, p.client.security().exportKeyingMaterial("app", null, 3));
            assertEquals(0, p.client.security().exportKeyingMaterial("app", null, 0).length);
            assertThrows(IllegalArgumentException.class, () -> p.client.security().exportKeyingMaterial("EXPORTER-zmux-session", null, 32));
            assertThrows(IllegalArgumentException.class, () -> p.client.security().exportKeyingMaterial("app", null, -1));
            byte[] a = p.client.security().sessionBinding().orElseThrow(), b = p.server.security().sessionBinding().orElseThrow();
            assertEquals(32, a.length);
            assertArrayEquals(a, b, "the same at both ends");
        }
    }

    @Test void failedExporterReadClosesWithInternalError() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var bad = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(mp(PipeAuth.builder().exporter(true).endToEnd(true).build())).build()).build();
            var good = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(mp(PipeAuth.builder().exporter(true).endToEnd(true).build())).build()).build();
            try (var l = Zmux.listener(ListenerConfig.of(good))) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(p[1].withCapabilities(caps -> caps.exporter((x, y, z) -> new byte[z])), JoinHint.inBand(TestAddr.peer("peer")));
                // The read fails in the step that establishes the session: open never returns it.
                var thrown = assertThrows(SessionClosedException.class, () -> Zmux.start(p[0].withCapabilities(caps -> caps.exporter((x, y, z) -> null)), Role.CLIENT, bad));
                var e = thrown.error();
                assertInstanceOf(SessionError.TransportClosed.class, e);
                assertEquals("INTERNAL_ERROR", ((SessionError.TransportClosed) e).name());
            }
        }
    }

    @Test void exporterOnACarrierWithoutOneIsAConfigurationError() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(mp(PipeAuth.builder().exporter(true).endToEnd(true).build())).build()).build();
            var p = MemoryPipe.pair(Framing.BYTE_STREAM);
            assertThrows(IllegalArgumentException.class, () -> Zmux.start(p[0], Role.CLIENT, cfg));
            p[1].reader().close();
            p[1].writer().close();
        }
    }

    @Test void splitExporterIsUplinkThenDownlink() {
        var up = MemoryPipe.pair(Framing.BYTE_STREAM);
        var down = MemoryPipe.pair(Framing.BYTE_STREAM);
        var reads = new AtomicInteger();
        var split = PipeIo.split(PipeIo.of(PipeIo.NO_READER, up[0].writer()).withCapabilities(caps -> caps.exporter(counting(reads, (byte) 1))),
                PipeIo.of(down[0].reader(), PipeIo.NO_WRITER).withCapabilities(caps -> caps.exporter(counting(reads, (byte) 2))));
        assertArrayEquals(new byte[] {1, 1, 2, 2}, split.capabilities().exporter().export("x", null, 2));
        var same = PipeIo.split(PipeIo.of(PipeIo.NO_READER, up[0].writer()).withCapabilities(caps -> caps.exporter(counting(reads, (byte) 1))),
                PipeIo.of(down[0].reader(), PipeIo.NO_WRITER).withCapabilities(caps -> caps.exporter(counting(reads, (byte) 1))));
        assertArrayEquals(new byte[] {1, 1}, same.capabilities().exporter().export("x", null, 2), "one connection, one value");
    }

    @Test void noExporter() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var p = pair(loops, mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), x -> x)) {
            assertThrows(NoExporterException.class, () -> p.client.security().exportKeyingMaterial("app", null, 8));
            assertThrows(IllegalArgumentException.class, () -> p.client.security().setJoinSecret(PSK), "without a deferred PSK");
            try (var st = p.client.openBi(Preamble.EMPTY)) { st.write(new byte[] {1}); } // The session lives on.
        }
    }

    @Test void flushOpensAStreamOnTheWire() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var p = pair(loops, mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), x -> x)) {
            try (var st = p.client.openBi(Preamble.EMPTY)) {
                st.flush();
                try (var in = p.server.acceptBi(WAIT)) {
                    assertNotNull(in, "the peer sees the stream without a byte");
                    in.write(new byte[] {4});
                    in.finish();
                    assertArrayEquals(new byte[] {4}, st.readToEnd(4));
                }
            }
        }
    }

    @Test void livenessRoundTrips() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var p = pair(loops, mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), x -> x)) {
            var want = Liveness.builder().keepAlivePeriod(Duration.ofSeconds(3)).suspectFloor(Duration.ofMillis(60)).deadTimeout(Duration.ofSeconds(2))
                    .noStandbyProbe().probeInterval(Duration.ofSeconds(5)).probeJitter(0.5).build();
            p.client.tuning().setLiveness(want);
            assertEquals(want, p.client.tuning().liveness());
            p.client.tuning().setLiveness(p.client.tuning().liveness());
            assertEquals(want, p.client.tuning().liveness(), "setting what it returns changes nothing");
            p.client.tuning().setLiveness(Liveness.defaults());
            assertEquals(Liveness.defaults(), p.client.tuning().liveness(), "not written is the default, not the start value");
            var off = Liveness.builder().noKeepAlivePeriod().noProbeInterval().probeJitter(0).build();
            p.client.tuning().setLiveness(off);
            assertEquals(off, p.client.tuning().liveness());
            assertTrue(p.client.tuning().liveness().keepAlivePeriod().isEmpty());
            assertThrows(IllegalArgumentException.class, () -> Liveness.builder().keepAlivePeriod(Duration.ofMillis(1)));
            assertThrows(IllegalArgumentException.class, () -> Liveness.builder().probeJitter(-1));
            var pipe0 = p.client.pipes().getFirst();
            pipe0.update(PipeUpdate.builder().liveness(PipeLiveness.builder().suspectFloor(Duration.ofMillis(100)).deadTimeout(Duration.ofSeconds(2))
                    .probeInterval(Duration.ofSeconds(3)).probeJitter(0).build()).build());
            pipe0.update(PipeUpdate.builder().liveness(PipeLiveness.builder().noProbeInterval().build()).build());
            pipe0.update(PipeUpdate.builder().clearLiveness().build());
        }
    }

    @Test void raisingTheStreamLimitGrantsCredit() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var s = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).maxIncomingStreams(4).build();
            var c = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var l = Zmux.listener(ListenerConfig.of(s))) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                try (var client = Zmux.start(p[0], Role.CLIENT, c); var server = l.accept(WAIT)) {
                    for (int i = 0; i < 4; i++) client.openBi(Preamble.EMPTY).flush();
                    assertThrows(java.io.InterruptedIOException.class, () -> client.openBi(Preamble.EMPTY, Duration.ofMillis(100)));
                    assertThrows(IllegalArgumentException.class, () -> server.tuning().raiseIncomingStreams(-1, 0));
                    server.tuning().raiseIncomingStreams(6, 0);
                    client.openBi(Preamble.EMPTY, WAIT).flush();
                }
            }
        }
    }

    @Test void shapingLimitsAreReplacedAtRuntime() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var p = pair(loops, mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), x -> x)) {
            var l = ShapingLimits.defaults().withRequired("cap", io.zmux.shaping.Account.balance(io.zmux.shaping.Account.Scope.DIRECTION, 5, 5, 0, 0));
            p.client.shaping().setLimits(l);
            assertEquals(l, p.client.shaping().limits());
        }
    }

    /** An admission over byte streams: more prefix on request, variants counted. */
    @Test void admissionAsksForMoreAndCountsVariants() throws Exception {
        var seen = new CopyOnWriteArrayList<Integer>();
        var more = new java.util.concurrent.CompletableFuture<Void>();
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var adm = Admission.builder(2, Admission.Decider.immediate((info, prefix) -> {
                seen.add(prefix.remaining());
                if (prefix.remaining() == 2) { more.complete(null); return Admission.Decision.more(6); }
                if (prefix.remaining() == 6) return new Admission.Decision(AdmissionVerdict.ACCEPT, 6, "v", 0, "x");
                return Admission.Decision.CLOSE;
            })).maxPeek(16).peekTimeout(WAIT).build();
            var lc = ListenerConfig.builder().session(cfg).admission(adm).build();
            try (var l = Zmux.listener(lc)) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                // The carrier starts with six bytes the accept skips, a byte at a time for the first.
                write(p[0], new byte[] {1});
                write(p[0], new byte[] {2});
                more.get(5, java.util.concurrent.TimeUnit.SECONDS);
                write(p[0], new byte[] {3, 4, 5, 6});
                try (var unused = Zmux.start(p[0], Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    assertNotNull(s);
                    assertEquals("v", s.admitted().orElse(null));
                    assertEquals(List.of(2, 6), seen);
                    var v = l.variantStats();
                    assertEquals(1, v.size());
                    assertEquals("x", v.getFirst().name());
                    assertEquals(1, v.getFirst().accepted());
                    assertEquals("x", s.pipes().getFirst().stats().orElseThrow().variant());
                }
            }
        }
    }

    /** A join held for the deferred PSK keeps its source's slot until it has its result. */
    @Test void heldJoinKeepsItsSourceSlot() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var s = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4)
                            .pipeAuth(mp(PipeAuth.builder().deferredPsk(true).endToEnd(true).build())).build()).build();
            var c = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4)
                            .pipeAuth(mp(PipeAuth.builder().deferredPsk(true).endToEnd(true).build())).build()).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(s).limits(ListenerLimits.builder().maxPendingPerSource(2).build()).build())) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("boot")));
                try (var client = Zmux.start(boot[0], Role.CLIENT, c); var server = l.accept(WAIT)) {
                    client.security().setJoinSecret(PSK);
                    var source = TestAddr.peer("joiner");
                    var j = MemoryPipe.pair(Framing.BYTE_STREAM);
                    l.adapter().handle(j[1], JoinHint.inBand(source));
                    try (var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
                        var pipe = workers.submit(() -> client.addPipe(j[0], PipeOptions.defaults()));
                        SessionTestSupport.await(server, () -> server.stats().joinPending() == 1);
                        var held = l.adapter().reserve(source, source);
                        assertNotNull(held);
                        try {
                            assertNull(l.adapter().reserve(source, source), "the deferred Join owns the other slot");
                            server.security().setJoinSecret(PSK);
                            assertTrue(PeerAttachedTest.held(server, pipe.get(20, java.util.concurrent.TimeUnit.SECONDS)));
                            var returned = l.adapter().reserve(source, source);
                            assertNotNull(returned, "the confirmed Join returned its admission slot");
                            returned.release();
                        } finally { held.release(); }
                    }
                }
            }
        }
    }

    /** The peek timeout during a round of more prefix ends the carrier undecided: no decision on too short a prefix. */
    @Test void moreRoundTimeoutAbandons() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var clock = new ManualClock();
        var timeout = Duration.ofMillis(100);
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            var adm = Admission.builder(1, Admission.Decider.immediate((i, b) -> {
                calls.incrementAndGet();
                return b.remaining() < 8 ? Admission.Decision.more(8) : Admission.Decision.CLOSE;
            })).maxPeek(8).peekTimeout(timeout).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).admission(adm).build())) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                var h = l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                write(p[0], new byte[] {1});
                // The second write is consumed only after MORE resumes input, still short of eight bytes.
                write(p[0], new byte[] {2});
                assertFalse(h.closed().isDone());
                assertEquals(List.of(timeout.toNanos()), clock.pending());
                clock.advance(timeout);
                h.closed().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(1, calls.get());
                assertEquals(1, l.stats().admission().peekTimedOut());
                assertEquals(0, l.stats().admission().closed());
            }
        }
    }

    @Test void thePositivePeekBoundsMessagesBeforeCallingTheHost() throws Exception {
        for (int max : new int[] {0, 8}) {
            var calls = new AtomicInteger();
            int limit = Math.max(4, max);
            var adm = Admission.builder(4, Admission.Decider.immediate((i, prefix) -> {
                assertEquals(limit, prefix.remaining());
                calls.incrementAndGet();
                return Admission.Decision.FALLBACK;
            })).maxPeek(max).build();
            assertThrows(IllegalArgumentException.class, () -> Admission.builder(4, adm.decider()).maxPeek(3));
            try (var loops = EventLoops.create(1);
                 var l = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())
                         .admission(adm).fallback(t -> null).build())) {
                for (int n : new int[] {limit + 1, limit}) {
                    var pair = MemoryPipe.pair(Framing.MESSAGES);
                    var h = l.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("messages")));
                    write(pair[0], new byte[n]);
                    h.closed().get(5, java.util.concurrent.TimeUnit.SECONDS);
                }
                assertEquals(1, calls.get());
                assertEquals(1, l.stats().admission().closed());
                assertEquals(0, l.stats().admission().tooLarge());
                assertEquals(1, l.stats().admission().fallback());
            }
        }
    }

    @Test void aTransformCanReplaceOrInheritTheAdmissionVariantOnTheSameCarrier() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var admission = Admission.builder(0, Admission.Decider.immediate((i, p) ->
                    new Admission.Decision(AdmissionVerdict.ACCEPT, 0, null, 0, "admitted"))).build();
            for (String result : List.of("", "wrapped")) {
                try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).admission(admission)
                        .inboundTransform((pipe, ctx) -> {
                            assertEquals("admitted", pipe.variant());
                            return java.util.concurrent.CompletableFuture.completedFuture(pipe.withVariant(result));
                        }).build())) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    l.adapter().handle(pair[1].withVariant("arrival"), JoinHint.inBand(TestAddr.peer("label")));
                    try (var unused = Zmux.start(pair[0], Role.CLIENT, cfg); var server = l.accept(WAIT)) {
                        assertEquals(result.isEmpty() ? "admitted" : result, server.pipes().getFirst().stats().orElseThrow().variant());
                        assertEquals("admitted", l.variantStats().getFirst().name());
                    }
                }
            }
        }
    }

    @Test void everyVariantHasItsOwnSortedCounter() throws Exception {
        int count = 70;
        var label = new AtomicInteger(count);
        var admission = Admission.builder(0, Admission.Decider.immediate((i, p) ->
                new Admission.Decision(AdmissionVerdict.CLOSE, 0, null, 0, Integer.toString(label.getAndDecrement())))).build();
        try (var loops = EventLoops.create(1);
             var l = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())
                     .admission(admission).build())) {
            for (int i = 0; i < count; i++) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("label"))).closed().get(5, java.util.concurrent.TimeUnit.SECONDS);
            }
            var snapshot = l.variantStats();
            var names = java.util.stream.IntStream.rangeClosed(1, count).mapToObj(Integer::toString).sorted().toList();
            assertEquals(names, snapshot.stream().map(Admission.VariantStat::name).toList());
            assertTrue(snapshot.stream().allMatch(v -> v.closed() == 1));
            assertEquals(snapshot.stream().mapToLong(Admission.VariantStat::closed).sum(), l.stats().admission().closed());
        }
    }

    /** A size past the largest record size cannot begin a first record. */
    @Test void firstBytesSizeBound() {
        assertEquals(FirstBytes.Kind.OTHER, FirstBytes.classify(new byte[] {(byte) 0x80, 0, 1, 0, 0}, Framing.BYTE_STREAM).kind());
        assertNotEquals(FirstBytes.Kind.OTHER, FirstBytes.classify(new byte[] {(byte) 0x80, 0, (byte) 0xff, (byte) 0xff}, Framing.BYTE_STREAM).kind());
    }

    @Test void moreBeyondTheBoundCloses() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var adm = Admission.builder(1, Admission.Decider.immediate((i, b) -> Admission.Decision.more(99))).maxPeek(8).peekTimeout(WAIT).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).admission(adm).build())) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                var h = l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                write(p[0], new byte[] {1});
                h.closed().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(1, l.stats().admission().closed());
            }
        }
    }

    /** A message-framed carrier: the first message whole is the prefix; skip is its length. */
    @Test void firstMessageIsThePrefix() throws Exception {
        var prefix = new java.util.concurrent.atomic.AtomicReference<byte[]>();
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var adm = Admission.builder(1, Admission.Decider.immediate((i, b) -> {
                byte[] copy = new byte[b.remaining()];
                b.duplicate().get(copy);
                prefix.set(copy);
                return Admission.Decision.accept(copy.length);
            })).maxPeek(16).peekTimeout(WAIT).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).admission(adm).build())) {
                var p = MemoryPipe.pair(Framing.MESSAGES);
                l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                write(p[0], new byte[] {9, 8, 7});
                try (var unused = Zmux.start(p[0], Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    assertNotNull(s, "the session's records follow the skipped message");
                    assertArrayEquals(new byte[] {9, 8, 7}, prefix.get());
                }
            }
        }
    }

    @Test void aFirstMessageAboveTheLimitIsClosed() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var adm = Admission.builder(1, Admission.Decider.immediate((i, b) -> Admission.Decision.accept(0))).maxPeek(8).maxMessage(4).peekTimeout(WAIT).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).admission(adm).build())) {
                var p = MemoryPipe.pair(Framing.MESSAGES);
                var h = l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                write(p[0], new byte[32]);
                h.closed().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(0, l.stats().admission().tooLarge());
                assertEquals(1, l.stats().admission().closed(), "the known length exceeds both the protocol and adapter limits");
            }
        }
    }

    private static void write(PipeIo io, byte[] b) throws Exception {
        var done = new java.util.concurrent.CompletableFuture<Void>();
        io.writer().write(OutboundBatch.of(ByteBuffer.wrap(b)), new PipeWriter.Completion() {
            @Override public void completed() { done.complete(null); }
            @Override public void failed(Throwable cause) { done.completeExceptionally(cause); }
        });
        done.get(5, java.util.concurrent.TimeUnit.SECONDS);
    }

    /** Outbound credentials belong to the listener and survive session selection. */
    @Test void listenerOwnsOutboundCredential() throws Exception {
        CarrierCredential chosenCredential = new CarrierCredential() {
            @Override public byte[] prefix(Admission.CarrierInfo info) { return new byte[0]; }
            @Override public HeaderField header(Admission.CarrierInfo info) { return new HeaderField("x", "y"); }
        };
        try (EventLoops loops = EventLoops.create(1)) {
            var base = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var chosen = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var l = Zmux.listener(ListenerConfig.builder().session(base).outboundCredential(chosenCredential).sessionConfig(request -> chosen).build())) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                try (var unused = Zmux.start(p[0], Role.CLIENT, base); var s = l.accept(WAIT)) {
                    assertSame(chosenCredential, l.outboundCredential());
                    assertFalse(s.isClosed());
                }
            }
        }
    }

    @Test void sessionConfigChoosesEachSession() throws Exception {
        var infos = new AtomicInteger();
        try (EventLoops loops = EventLoops.create(1)) {
            var base = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var chosen = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4)
                            .pipeAuth(mp(PipeAuth.builder().deferredPsk(true).endToEnd(true).build())).build()).build();
            var c = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(4)
                            .pipeAuth(mp(PipeAuth.builder().deferredPsk(true).endToEnd(true).build())).build()).build();
            var lc = ListenerConfig.builder().session(base).offerConfig(request -> chosen)
                    .sessionConfig(request -> { infos.incrementAndGet(); return request.offered().orElseThrow(); }).build();
            try (var l = Zmux.listener(lc)) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                try (var unused = Zmux.start(p[0], Role.CLIENT, c); var s = l.accept(WAIT)) {
                    assertNotNull(s);
                    assertEquals(1, infos.get());
                    SessionTestSupport.await(s, () -> s.info().joinPending());
                }
            }
            var failing = ListenerConfig.builder().session(base).sessionConfig(request -> { throw new IllegalStateException("no"); }).build();
            try (var l = Zmux.listener(failing)) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                var h = l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                var ended = new java.util.concurrent.CompletableFuture<Void>();
                Thread.ofVirtual().start(() -> {
                    // The parameters went out before the choice failed: the client may hold a session, which then ends.
                    try (var s = Zmux.start(p[0], Role.CLIENT, base)) {
                        assertInstanceOf(SessionError.TransportClosed.class, s.awaitClosed());
                        ended.complete(null);
                    } catch (IOException refused) {
                        ended.complete(null);
                    } catch (Throwable other) {
                        ended.completeExceptionally(other);
                    }
                });
                h.closed().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
                ended.get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(1, l.stats().rejected());
            }
        }
    }

    @Test void variantReachesShapingAndEvents() throws Exception {
        var shaped = new CopyOnWriteArrayList<String>();
        try (EventLoops loops = EventLoops.create(1)) {
            var c = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var l = Zmux.listener(ListenerConfig.of(c))) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("peer")));
                try (var client = Zmux.start(p[0].withVariant("w"), Role.CLIENT, c); var unused = l.accept(WAIT)) {
                    client.shaping().setShaper(pipe -> { shaped.add(pipe.variant()); return null; }, null);
                    try (var st = client.openBi(Preamble.EMPTY)) {
                        st.write(new byte[] {1});
                        st.flush();
                    }
                    assertEquals("w", client.pipes().getFirst().stats().orElseThrow().variant());
                    assertEquals(List.of("w"), shaped);
                }
            }
        }
    }

    /** A failure inside the endpoint sends the peer CONNECTION_CLOSE with INTERNAL_ERROR, for an Error too. */
    @Test void aFailureOnTheLoopSendsInternalError() throws Exception {
        for (Throwable t : List.of(new IllegalStateException("bug"), new AssertionError("bug"), new StackOverflowError())) {
            try (EventLoops loops = EventLoops.create(1); var p = pair(loops, mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), x -> x)) {
                p.client.driver.post(() -> {
                    if (t instanceof Error e) throw e;
                    throw (RuntimeException) t;
                });
                var e = p.server.awaitClosed();
                assertInstanceOf(SessionError.TransportClosed.class, e, t.toString());
                assertEquals("INTERNAL_ERROR", ((SessionError.TransportClosed) e).name());
                assertTrue(((SessionError.TransportClosed) e).remote());
            }
        }
    }

    /**
     * Holds the writes of a writer while closed: a write is in flight until the gate opens.
     * A close or an abort waits for the held writes and then goes on.
     */
    private static final class Gate {
        private boolean open = true;
        private final java.util.ArrayDeque<Runnable> held = new java.util.ArrayDeque<>();

        synchronized void close() { open = false; }

        void open() {
            java.util.List<Runnable> run;
            synchronized (this) { open = true; run = new java.util.ArrayList<>(held); held.clear(); }
            run.forEach(Runnable::run);
        }

        private void run(Runnable r) {
            synchronized (this) { if (!open) { held.add(r); return; } }
            r.run();
        }

        PipeIo wrap(PipeIo io) {
            PipeWriter w = io.writer();
            PipeWriter gated = new PipeWriter() {
                @Override public void write(OutboundBatch batch, Completion done) { run(() -> w.write(batch, done)); }
                @Override public void close() { run(w::close); }
                @Override public void abort(Throwable cause) { run(() -> w.abort(cause)); }
            };
            return io.withHalves(io.reader(), gated);
        }
    }

    /** The CONNECTION_CLOSE of a failure waits for a write still in flight on the carrier, and then goes out. */
    @Test void aFailureWithAWriteInFlightStillSendsInternalError() throws Exception {
        var gate = new Gate();
        try (EventLoops loops = EventLoops.create(1); var p = pair(loops, mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()), mp(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()),
                new java.util.function.UnaryOperator<>() {
                    int n;
                    @Override public PipeIo apply(PipeIo io) { return n++ == 1 ? gate.wrap(io) : io; } // the server side comes first, then the client
                })) {
            gate.close();
            p.client.openBi(Preamble.EMPTY).write(ByteBuffer.wrap(new byte[] {1})); // in flight until the gate opens
            p.client.driver.post(() -> { throw new IllegalStateException("bug"); });
            gate.open();
            var e = p.server.awaitClosed();
            assertInstanceOf(SessionError.TransportClosed.class, e, String.valueOf(e));
            assertEquals("INTERNAL_ERROR", ((SessionError.TransportClosed) e).name());
        }
    }
}
