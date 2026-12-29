package io.zmux;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The listener's classification: every pipe input handed to it is counted once, in exactly
 * one of sessions, joins, rejected, refused and timedOut, and setupFailures stays out of that sum.
 */
@Timeout(60)
class ListenerStatsTest {
    static long sum(ListenerStats s) {
        return s.sessions() + s.joins() + s.rejected() + s.refused() + s.timedOut();
    }

    @Test void pendingCarrierTimersFollowTheirClockDomains() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var initial = Duration.ofHours(1);
        clock.advance(initial);
        var delay = Duration.ofMillis(1);
        var firstRecord = ListenerLimits.DEFAULT_FIRST_RECORD_TIMEOUT;
        try (var loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                    .shaping(ShapingConfig.builder().shaper(ShapingTest.firstDelay(delay.toNanos(), false)).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
                var carrier = GlobalBoundTest.handle(listener, "unclassified");
                carrier.sink.get();
                var loop = loops.next();
                loop.advanceTimersForTests(firstRecord.plusSeconds(1).toNanos()).get();
                assertEquals(0, listener.stats().timedOut(), "elapsed host time does not expire the first record");
                assertEquals(0, carrier.written.get(), "the parameters are held until the shaping deadline");
                assertTrue(clock.pending().contains(initial.plus(delay).toNanos()), "the shaping wake is armed on the session clock");
                clock.advance(delay);
                SessionTestSupport.await(loops, () -> carrier.written.get() > 0);
                clock.advance(firstRecord.minus(delay));
                SessionTestSupport.await(loops, () -> listener.stats().timedOut() == 1);
            }
        }
    }

    static PipeIo bytes(byte[] b) {
        PipeIo[] p = MemoryPipe.pair(Framing.BYTE_STREAM);
        p[0].writer().write(OutboundBatch.of(ByteBuffer.wrap(b)), new PipeWriter.Completion() {
            @Override public void completed() {}
            @Override public void failed(Throwable cause) {}
        });
        // Once the listener ends its output, there is no further input to drain.
        TakeoverTest.reading(p[0], p[0].writer()::close);
        return p[1];
    }

    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void everyPipeInputCountsOnceInOneOutcome() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            var deadline = Duration.ofMinutes(1);
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(deadline).firstRecordTimeout(deadline).maxPendingPerSource(2).build()).build();
            int inputs = 0;
            try (var l = Zmux.listener(lc)) {
                assertEquals(0, l.stats().peakPending());
                // A split bootstrap: two carriers, one input, one session.
                var up = MemoryPipe.pair(Framing.BYTE_STREAM);
                var down = MemoryPipe.pair(Framing.BYTE_STREAM);
                String token = SplitBootstrapTest.token(1);
                l.adapter().handle(PipeIo.of(up[1].reader(), PipeIo.NO_WRITER), JoinHint.pair(token, true, TestAddr.peer("a"))).closed();
                // Its halves arrive together: each holds a slot of its source until it waits for the other.
                l.adapter().handle(PipeIo.of(PipeIo.NO_READER, down[1].writer()), JoinHint.pair(token, false, TestAddr.peer("a2"))).closed();
                inputs++;
                var connecting = ex.submit(() -> Zmux.start(PipeIo.split(PipeIo.of(PipeIo.NO_READER, up[0].writer()), PipeIo.of(down[0].reader(), PipeIo.NO_WRITER)), Role.CLIENT, cfg));
                try (var client = connecting.get(5, TimeUnit.SECONDS); var server = l.accept(Duration.ofSeconds(5))) {
                    assertNotNull(server);
                    SessionTestSupport.await(loops, () -> l.stats().sessions() == 1);
                    assertEquals(2, l.stats().peakPending(), "both halves held slots before the session");
                    // The token again: a replayed half, rejected.
                    l.adapter().handle(PipeIo.of(PipeIo.NO_READER, MemoryPipe.pair(Framing.BYTE_STREAM)[1].writer()),
                            JoinHint.pair(token, false, TestAddr.peer("b"))).closed().get(20, TimeUnit.SECONDS);
                    inputs++;
                    assertEquals(1, l.stats().rejected());
                    // An uplink half without a first record: ended by the handshake timeout, on its own.
                    var half = new GlobalBoundTest.Fake(true, false);
                    var alone = l.adapter().handle(half.io, JoinHint.pair(SplitBootstrapTest.token(2), true, TestAddr.peer("c")));
                    half.sink.get(20, TimeUnit.SECONDS);
                    expire(loops, deadline, alone);
                    inputs++;
                    assertEquals(1, l.stats().timedOut());
                    // Not zmux at all: rejected.
                    l.adapter().handle(bytes("GET / HTTP/1.1\r\n\r\n".getBytes(UTF_8)),
                            JoinHint.inBand(TestAddr.peer("d"))).closed().get(20, TimeUnit.SECONDS);
                    inputs++;
                    assertEquals(2, l.stats().rejected());
                    // A pending carrier and an adapter reservation fill the source's two slots.
                    var idle = new GlobalBoundTest.Fake();
                    var pending = l.adapter().reserve(TestAddr.peer("e"), null).handle(idle.io, JoinHint.inBand(TestAddr.peer("e")));
                    idle.sink.get(20, TimeUnit.SECONDS);
                    inputs++;
                    var held = l.adapter().reserve(TestAddr.peer("e"), null);
                    assertNotNull(held);
                    try { assertNull(l.adapter().reserve(TestAddr.peer("e"), null)); }
                    finally { held.release(); }
                    inputs++;
                    assertEquals(1, l.stats().refused());
                    expire(loops, deadline, pending);
                    assertEquals(2, l.stats().timedOut());
                    // An adapter's connection that never became an input.
                    l.adapter().countSetupFailure();
                    ListenerStats s = l.stats();
                    assertEquals(new ListenerStats(1, 0, 1, 2, 1, 2, new AdmissionStats(0, 0, 0, 0, 0, 0, 0, 0, 0), 2), s);
                    assertEquals(inputs, sum(s), "every input once");
                    client.close(); server.close(); client.awaitClosed(); server.awaitClosed();
                }
            }
            Leaks.none(loops);
        }
    }

    @Test void aStalledCarrierCountsInTheAdmissionWhenDecided() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var deadline = Duration.ofMinutes(1);
            var lc = ListenerConfig.builder().session(cfg)
                    .admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> Admission.Decision.STALL))
                            .stall(deadline, deadline).build()).build();
            try (var l = Zmux.listener(lc)) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                var admitted = l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("s")));
                assertEquals(AdmissionVerdict.STALL, admitted.verdict().toCompletableFuture().get(5, TimeUnit.SECONDS));
                SessionTestSupport.await(loops, () -> l.stats().admission().stalled() == 1);
                assertEquals(0, sum(l.stats()), "an admission's decision is no pipe input");
                assertFalse(admitted.closed().isDone(), "the stalled carrier still holds its slot");
                expire(loops, deadline, admitted);
                assertEquals(1, l.stats().admission().stalled());
                assertEquals(0, sum(l.stats()));
                p[0].reader().close(); p[0].writer().close();
            }
            Leaks.none(loops);
        }
    }

    /**
     * A first record that is not a well-formed Hello (empty, a truncated or trailing-garbage
     * body, another frame type) is closed and counted rejected, and leaves the established session working.
     */
    @Test void aFirstRecordThatIsNoHelloIsRejectedAndLeavesTheSessionAlone() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(8).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()).build();
            var lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().firstRecordTimeout(Duration.ofSeconds(10)).build()).build();
            try (var l = Zmux.listener(lc)) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("peer"))).closed();
                try (var c = Zmux.start(boot[0], Role.CLIENT, cfg); var s = l.accept(Duration.ofSeconds(5))) {
                    assertNotNull(s);
                    byte[] tag = {(byte) 0x9a, 0x24, (byte) 0xde, 0x36};
                    byte[][] records = {
                            {0x00}, // an empty record
                            record(tag, new byte[] {0x3f}, new byte[21]), // the join tag, its body truncated
                            record(tag, new byte[22]), // the join tag over a zero body
                            record(tag, new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff}, new byte[18]), // a garbled join, a second frame after it
                            record(new byte[] {0x01, 0x00}, new byte[24]), // two frames of another type
                    };
                    for (int i = 0; i < records.length; i++) {
                        long before = l.stats().rejected();
                        l.adapter().handle(bytes(records[i]), JoinHint.inBand(TestAddr.literal("peer"))).closed().get(5, TimeUnit.SECONDS); // closed
                        int n = i;
                        SessionTestSupport.await(loops, () -> l.stats().rejected() == before + 1);
                        assertEquals(0, l.stats().joins(), "record " + n);
                    }
                    assertFalse(s.closed().isDone() || c.closed().isDone(), "the session is not affected");
                    try (var st = c.openBi(Preamble.EMPTY)) {
                        st.write(new byte[] {7, 8, 9});
                        st.finish();
                        try (var in = s.acceptBi(Duration.ofSeconds(5))) { assertArrayEquals(new byte[] {7, 8, 9}, in.readToEnd(16)); }
                    }
                }
            }
        }
    }

    /** Drive the listener's native timer only after the test has observed the registered stage. */
    static void expire(EventLoops loops, Duration interval, io.zmux.adapter.Handled handled) throws Exception {
        loops.next().advanceTimersForTests(interval.toNanos()).get(20, TimeUnit.SECONDS);
        handled.closed().get(20, TimeUnit.SECONDS);
    }

    /** A record of the concatenated body parts, prefixed with its one-byte Size. */
    static byte[] record(byte[]... parts) {
        var o = new ByteArrayOutputStream();
        int n = 0;
        for (byte[] p : parts) n += p.length;
        o.write(n);
        for (byte[] p : parts) o.writeBytes(p);
        return o.toByteArray();
    }
}
