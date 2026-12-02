package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.helper.PacketStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Splice completion progress (splice-hooks.md, Completion progress; vectors P-*): cumulative
 * per-direction snapshots from the one counter behind the result, ordered per direction, one
 * final notification each before the splice completes, observers detached on failure, and
 * directions independent. Synchronised with latches only; no timing assertions.
 */
@Timeout(60)
class SpliceProgressTest {
    private static final long GUARD = 30;

    /** Notifications per direction, in arrival order. */
    static final class Recorder implements java.util.function.Consumer<SpliceProgress> {
        final ConcurrentLinkedQueue<SpliceProgress> aToB = new ConcurrentLinkedQueue<>(), bToA = new ConcurrentLinkedQueue<>();

        @Override public void accept(SpliceProgress p) {
            (p.direction() == SpliceUnit.Direction.A_TO_B ? aToB : bToA).add(p);
        }

        /** Monotonic, nonzero increments, exactly one final at the end, equal to the result. */
        static void check(List<SpliceProgress> seq, SpliceDirection result) {
            assertFalse(seq.isEmpty());
            long bytes = 0, dg = 0;
            for (int i = 0; i < seq.size(); i++) {
                var p = seq.get(i);
                assertTrue(p.bytes() >= bytes && p.datagramBytes() >= dg, "monotonic");
                assertEquals(i == seq.size() - 1, p.last(), "one final, last");
                if (!p.last()) assertTrue(p.bytes() > bytes || p.datagramBytes() > dg, "a nonzero increment");
                bytes = p.bytes(); dg = p.datagramBytes();
            }
            assertEquals(result.bytes(), bytes, "final bytes = result");
            assertEquals(result.datagramBytes(), dg, "final datagram bytes = result");
        }
    }

    static final class Boom extends Error {
        @java.io.Serial private static final long serialVersionUID = 1L;
        Boom() { super("observer error"); }
    }

    static ZmuxConfig config(EventLoops loops) { return ZmuxConfig.builder().eventLoops(loops).build(); }

    /** P-CHUNK, P-FINAL-ONCE (normal end): chunked progress, one final per direction, equal to the result. */
    @Test void chunksReportCumulativeProgressAndOneFinalPerDirection() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops))) {
            var seen = new Recorder();
            var splice = Zmux.splice(relay.a, relay.b, SpliceOptions.builder().chunk(4).progress(seen).build()).toCompletableFuture();
            var peer = relay.destination();
            relay.endpoint.write(new byte[4]); relay.endpoint.write(new byte[4]); relay.endpoint.write(new byte[3]);
            relay.endpoint.finish();
            assertEquals(12, SessionTest.readAll(peer).length);
            peer.finish();
            assertEquals(0, SessionTest.readAll(relay.endpoint).length);
            var result = splice.get(GUARD, TimeUnit.SECONDS);
            var forward = List.copyOf(seen.aToB);
            Recorder.check(forward, result.aToB());
            for (int i = 1; i < forward.size(); i++) assertTrue(forward.get(i).bytes() - forward.get(i - 1).bytes() <= 4, "per chunk");
            assertEquals(12, result.aToB().bytes());
            var backward = List.copyOf(seen.bToA);
            assertEquals(List.of(new SpliceProgress(SpliceUnit.Direction.B_TO_A, 0, 0, true)), backward, "a final without an increment");
            peer.close();
        }
    }

    /**
     * P-BLOCK-CROSS, P-BLOCK-SESSION, P-RETURN: an observer blocked in one direction holds back
     * neither the other direction nor the sessions, and the splice does not complete before it returns.
     */
    @Test void aBlockedObserverHoldsBackOnlyItsDirectionAndTheEnd() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops));
             var tasks = Executors.newVirtualThreadPerTaskExecutor()) {
            var release = new CountDownLatch(1);
            var blocked = new CountDownLatch(1);
            var seen = new Recorder();
            var splice = Zmux.splice(relay.a, relay.b, SpliceOptions.builder().progress(p -> {
                if (p.direction() == SpliceUnit.Direction.A_TO_B) {
                    blocked.countDown();
                    try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                }
                seen.accept(p);
            }).build()).toCompletableFuture();
            var peer = relay.destination();
            assertTrue(blocked.await(GUARD, TimeUnit.SECONDS)); // A to B's first notification is held
            // B to A still forwards and reports.
            byte[] reply = new byte[200_000];
            Future<?> replying = tasks.submit(() -> { peer.write(reply); peer.finish(); return null; });
            assertEquals(reply.length, SessionTest.readAll(relay.endpoint).length);
            replying.get(GUARD, TimeUnit.SECONDS);
            // The sessions go on: another stream of the same sessions.
            var other = relay.left.client().openStream();
            other.write(new byte[] {1, 2, 3}); other.finish();
            var otherPeer = relay.left.server().acceptStream(Duration.ofSeconds(GUARD));
            assertEquals(3, SessionTest.readAll(otherPeer).length);
            relay.endpoint.finish();
            while (seen.bToA.stream().noneMatch(SpliceProgress::last)) Thread.onSpinWait();
            assertFalse(splice.isDone(), "the splice waits for the blocked observer");
            release.countDown();
            assertEquals(1, SessionTest.readAll(peer).length);
            var result = splice.get(GUARD, TimeUnit.SECONDS);
            Recorder.check(List.copyOf(seen.aToB), result.aToB());
            Recorder.check(List.copyOf(seen.bToA), result.bToA());
            assertEquals(reply.length, result.bToA().bytes());
            other.close(); otherPeer.close(); peer.close();
        }
    }

    /** P-PANIC: a throwing observer is detached for its direction; forwarding and the result are unaffected. */
    @Test void aThrowingObserverIsDetachedAndTheSpliceCompletes() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops))) {
            var calls = new AtomicInteger();
            var seen = new Recorder();
            var splice = Zmux.splice(relay.a, relay.b, SpliceOptions.builder().chunk(1000).progress(p -> {
                if (p.direction() == SpliceUnit.Direction.A_TO_B) {
                    calls.incrementAndGet();
                    throw new IllegalStateException("observer failure");
                }
                seen.accept(p);
            }).build()).toCompletableFuture();
            var peer = relay.destination();
            relay.endpoint.write(new byte[10_000]); relay.endpoint.finish();
            assertEquals(10_001, SessionTest.readAll(peer).length);
            peer.finish();
            var result = splice.get(GUARD, TimeUnit.SECONDS);
            assertEquals(1, calls.get(), "never called again, not even for the final notification");
            assertEquals(new SpliceEnd.Finished(), result.aToB().end());
            assertEquals(10_001, result.aToB().bytes());
            Recorder.check(List.copyOf(seen.bToA), result.bToA());
            peer.close();
        }
    }

    /** P-JAVA-ERROR: an Error detaches the observer and reaches the caller after the splice ended normally. */
    @Test void anErrorFromTheObserverIsRethrownAfterTheSpliceEnded() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops))) {
            var calls = new AtomicInteger();
            var splice = Zmux.splice(relay.a, relay.b, SpliceOptions.builder().progress(p -> {
                if (p.direction() == SpliceUnit.Direction.A_TO_B && calls.getAndIncrement() == 0) throw new Boom();
            }).build()).toCompletableFuture();
            var peer = relay.destination();
            relay.endpoint.write(new byte[5000]); relay.endpoint.finish();
            assertEquals(5001, SessionTest.readAll(peer).length, "forwarding and the FIN unaffected");
            peer.finish();
            assertEquals(0, SessionTest.readAll(relay.endpoint).length);
            var failure = assertThrows(ExecutionException.class, () -> splice.get(GUARD, TimeUnit.SECONDS));
            assertInstanceOf(Boom.class, failure.getCause());
            assertEquals(1, calls.get());
            peer.close();
        }
    }

    /** P-ORDER, P-FINAL-ONCE (abort): in a controlled splice the final notification precedes DirectionFinished. */
    @Test void theFinalNotificationPrecedesDirectionFinished() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops))) {
            var order = new ConcurrentLinkedQueue<String>();
            var options = SpliceOptions.builder()
                    .progress(p -> { if (p.last()) order.add(p.direction() + " final"); })
                    .events((d, e) -> { if (e instanceof SpliceController.DirectionFinished) order.add(d + " finished"); })
                    .build();
            var controller = Zmux.spliceControlled(relay.a, relay.b, options);
            var peer = relay.destination();
            assertEquals(1, peer.read(new byte[1], 0, 1));
            controller.abort(5);
            var result = controller.result().toCompletableFuture().get(GUARD, TimeUnit.SECONDS);
            assertEquals(1, result.aToB().bytes());
            // DirectionFinished may be delivered after the result: wait for both (bounded by the class timeout).
            while (order.stream().filter(e -> e.endsWith(" finished")).skip(1).findAny().isEmpty()) Thread.onSpinWait();
            var seen = new ArrayList<>(order);
            for (var d : SpliceUnit.Direction.values()) {
                int fin = seen.indexOf(d + " final"), end = seen.indexOf(d + " finished");
                assertTrue(fin >= 0 && end > fin, seen.toString());
                assertEquals(fin, seen.lastIndexOf(d + " final"), "exactly one final");
            }
            peer.close();
        }
    }

    /** P-FINAL-ONCE, P-CANCEL-ACCEPTED: a source reset, a target STOP and an abort each end every direction with one final equal to the result. */
    @Test void everyEndIssuesOneFinalPerDirectionEqualToTheResult() throws Exception {
        for (String cause : List.of("reset", "stop", "abort")) {
            try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops))) {
                var seen = new Recorder();
                var controller = Zmux.spliceControlled(relay.a, relay.b, SpliceOptions.builder().progress(seen).build());
                var peer = relay.destination();
                relay.endpoint.write(new byte[3000]);
                byte[] got = new byte[3001];
                for (int off = 0; off < got.length; ) off += peer.read(got, off, got.length - off);
                switch (cause) {
                    case "reset" -> relay.endpoint.reset(9);
                    case "stop" -> peer.stop(9);
                    default -> controller.abort(9);
                }
                if (!cause.equals("abort")) {
                    peer.finish(); // the other direction ends normally
                    assertEquals(0, SessionTest.readAll(relay.endpoint).length);
                }
                var result = controller.result().toCompletableFuture().get(GUARD, TimeUnit.SECONDS);
                Recorder.check(List.copyOf(seen.aToB), result.aToB());
                Recorder.check(List.copyOf(seen.bToA), result.bToA());
                assertEquals(3001, result.aToB().bytes(), cause + ": accepted bytes stay complete");
                peer.close();
            }
        }
    }

    /**
     * P-FINAL-ONCE for limiter failure, hook failure and wait timeout (manual splice clock): the
     * failing direction and the other each end with one final equal to the result.
     */
    @Test void failuresEndEveryDirectionWithOneFinalEqualToTheResult() throws Exception {
        record Case(String name, java.util.function.Function<SpliceHooksTest.ManualClock, SpliceOptions.Builder> options,
                    Class<? extends SpliceEnd> end) {}
        var timeout = Duration.ofMillis(1);
        io.zmux.helper.Limiter failing = new io.zmux.helper.Limiter() {
            @Override public long maxBurstBytes() { return Long.MAX_VALUE; }
            @Override public java.util.concurrent.CompletionStage<Long> acquire(long min, long max) {
                return java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException("limiter down"));
            }
            @Override public long tryAcquire(long min, long max) { return 0; }
            @Override public void refund(long n) {}
        };
        var cases = List.of(
                new Case("limiter_failed", c -> SpliceOptions.builder().aToB(failing), SpliceEnd.LimiterFailed.class),
                new Case("hook_failed", c -> SpliceOptions.builder().hooksAToB(new SpliceHooks(List.of(unit -> {
                    throw new IllegalStateException("hook down");
                }), List.of(), List.of())), SpliceEnd.HookFailed.class),
                new Case("wait_timeout", c -> SpliceOptions.builder().clock(c).hooksAToB(new SpliceHooks(List.of(unit ->
                        new SpliceHook.Pass(SpliceWait.after(Duration.ofDays(1), timeout))), List.of(), List.of())),
                        SpliceEnd.WaitTimeout.class));
        for (var c : cases) {
            var clock = new SpliceHooksTest.ManualClock();
            try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops))) {
                relay.b.flush(); // opened at the peer before anything is forwarded: the failure may come first
                var peer = relay.destination();
                var seen = new Recorder();
                // The byte Relay sent to open the stream is already available to the splice.
                var controller = Zmux.spliceControlled(relay.a, relay.b, c.options().apply(clock).progress(seen).build());
                if (c.end() == SpliceEnd.WaitTimeout.class) {
                    clock.whenScheduled(timeout.toNanos()).get(GUARD, TimeUnit.SECONDS);
                    clock.advance(timeout);
                }
                assertInstanceOf(c.end(), controller.aToB().finished().toCompletableFuture().get(GUARD, TimeUnit.SECONDS), c.name());
                peer.finish(); // the other direction ends normally
                assertEquals(0, SessionTest.readAll(relay.endpoint).length, c.name());
                var result = controller.result().toCompletableFuture().get(GUARD, TimeUnit.SECONDS);
                Recorder.check(List.copyOf(seen.aToB), result.aToB());
                Recorder.check(List.copyOf(seen.bToA), result.bToA());
                peer.close();
            }
        }
    }

    /** P-PARTIAL: a target window smaller than the chunk gives partial writes; progress stays monotonic and ends at the result. */
    @Test void partialWritesReportMonotonicProgress() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var small = ZmuxConfig.builder().eventLoops(loops).initialStreamReceiveWindow(4096).maxStreamReceiveWindow(4096).build();
            try (var relay = new SpliceTest.Relay(config(loops), small)) {
                var seen = new Recorder();
                var splice = Zmux.splice(relay.a, relay.b, SpliceOptions.builder().progress(seen).build()).toCompletableFuture();
                var peer = relay.destination();
                relay.endpoint.write(new byte[50_000]); relay.endpoint.finish();
                assertEquals(50_001, SessionTest.readAll(peer).length);
                peer.finish();
                var result = splice.get(GUARD, TimeUnit.SECONDS);
                var forward = List.copyOf(seen.aToB);
                Recorder.check(forward, result.aToB());
                assertTrue(forward.size() > 2, "several partial completions");
                peer.close();
            }
        }
    }

    /** P-CUT-CAPSULE: a DATAGRAM capsule cut by a reset before its last byte counts in neither field. */
    @Test void aCapsuleCutByAResetCountsNowhere() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var left = Pair.memory(config(loops)); var right = Pair.memory(config(loops))) {
            ZmuxStream raw = left.client().openStream(PacketStreamTest.HELLO);
            raw.flush();
            ZmuxStream a = left.server().acceptStream(Duration.ofSeconds(GUARD));
            ZmuxStream b = right.client().openStream(PacketStreamTest.HELLO);
            b.flush();
            var seen = new Recorder();
            var splice = Zmux.splicePackets(a, b, SpliceOptions.builder().progress(seen).build()).toCompletableFuture();
            var peer = right.server().acceptStream(Duration.ofSeconds(GUARD));
            var head = io.zmux.internal.wire.Capsule.encodeHeader(io.zmux.internal.wire.Capsule.DATAGRAM, 1, 1000);
            int headLength = head.remaining();
            raw.write(head); raw.write(ByteBuffer.wrap(new byte[400])); raw.flush();
            byte[] got = new byte[headLength + 400];
            for (int off = 0; off < got.length; ) off += peer.read(got, off, got.length - off); // the cut capsule's start was forwarded
            raw.reset(3);
            peer.finish();
            var result = splice.get(GUARD, TimeUnit.SECONDS).aToB();
            assertEquals(0, result.bytes());
            assertEquals(0, result.datagramBytes());
            Recorder.check(List.copyOf(seen.aToB), result);
            raw.close(); peer.close();
        }
    }

    /**
     * Calling context (contract): a full backlog pauses the direction and never drops, reorders or
     * coalesces; the final is delivered after every earlier call; delivery resumes the splice once.
     */
    @Test void aFullBacklogPausesTheDirectionWithoutDroppingAnything() {
        var queued = new java.util.ArrayDeque<Runnable>();
        var resumed = new AtomicInteger();
        var seen = new ArrayList<SpliceProgress>();
        var tap = new SpliceProgressTap(SpliceUnit.Direction.B_TO_A, seen::add, queued::add, resumed::incrementAndGet);
        for (int i = 0; i < SpliceProgressTap.BACKLOG - 1; i++) tap.bytes(1);
        assertFalse(tap.backlogged());
        tap.bytes(1);
        assertTrue(tap.backlogged(), "the direction pauses at a full backlog");
        tap.datagram(5); // completions already under way still count and queue
        tap.finish();
        assertFalse(tap.delivered().isDone(), "not before every earlier call returned");
        while (!queued.isEmpty()) queued.poll().run();
        assertTrue(tap.delivered().isDone());
        assertFalse(tap.backlogged());
        assertEquals(1, resumed.get(), "the paused direction is woken once");
        assertEquals(SpliceProgressTap.BACKLOG + 2, seen.size(), "nothing dropped or coalesced");
        for (int i = 0; i < SpliceProgressTap.BACKLOG; i++) assertEquals(i + 1, seen.get(i).bytes(), "in issue order");
        assertEquals(new SpliceProgress(SpliceUnit.Direction.B_TO_A, SpliceProgressTap.BACKLOG, 5, true), seen.getLast());
    }

    /** P-ZERO-IMPACT: the observer selects no other path and changes no copy counter. */
    @Test void anObserverChangesNoPathOrCopyCounter() throws Exception {
        SpliceDirection[] results = new SpliceDirection[2];
        for (int run = 0; run < 2; run++) {
            try (EventLoops loops = EventLoops.create(2); var relay = new SpliceTest.Relay(config(loops))) {
                var builder = SpliceOptions.builder();
                if (run == 1) builder.progress(p -> {});
                var splice = Zmux.splice(relay.a, relay.b, builder.build()).toCompletableFuture();
                var peer = relay.destination();
                relay.endpoint.write(new byte[100_000]); relay.endpoint.finish();
                assertEquals(100_001, SessionTest.readAll(peer).length);
                peer.finish();
                results[run] = splice.get(GUARD, TimeUnit.SECONDS).aToB();
                peer.close();
            }
        }
        assertEquals(results[0].bytes(), results[1].bytes());
        assertEquals(results[0].payloadCopyBytes(), results[1].payloadCopyBytes());
        assertEquals(results[0].mirrorCopyBytes(), results[1].mirrorCopyBytes());
        assertEquals(results[0].hookCalls(), results[1].hookCalls());
        assertEquals(0, results[1].hookCalls(), "no hook or control work");
    }

    /**
     * P-PACKETS-DATAGRAM, P-PACKETS-OPAQUE: a packet relay counts a forwarded DATAGRAM capsule's
     * payload as datagram bytes and only the Value of other capsules as bytes; no header counts.
     */
    @Test void aPacketRelayCountsCapsulePayloadsNotHeaders() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var left = Pair.memory(config(loops)); var right = Pair.memory(config(loops))) {
            ZmuxStream raw = left.client().openStream(PacketStreamTest.HELLO);
            raw.flush();
            ZmuxStream a = left.server().acceptStream(Duration.ofSeconds(GUARD));
            ZmuxStream b = right.client().openStream(PacketStreamTest.HELLO);
            b.flush();
            var seen = new Recorder();
            var splice = Zmux.splicePackets(a, b, SpliceOptions.builder().progress(seen).build()).toCompletableFuture();
            var capsule = io.zmux.internal.wire.Capsule.encodeHeader(io.zmux.internal.wire.Capsule.DATAGRAM, 300, 1000);
            var opaque = io.zmux.internal.wire.Capsule.encodeHeader(0x29, 0, 700);
            var wire = ByteBuffer.allocate(capsule.remaining() + 1000 + opaque.remaining() + 700);
            wire.put(capsule).put(new byte[1000]).put(opaque).put(new byte[700]);
            byte[] bytes = wire.array();
            raw.write(bytes); raw.finish();
            var peer = right.server().acceptStream(Duration.ofSeconds(GUARD));
            assertArrayEquals(bytes, SessionTest.readAll(peer));
            peer.finish();
            var result = splice.get(GUARD, TimeUnit.SECONDS).aToB();
            assertEquals(700, result.bytes(), "the opaque capsule's Value only");
            assertEquals(1000, result.datagramBytes(), "the DATAGRAM capsule's payload, its context excluded");
            Recorder.check(List.copyOf(seen.aToB), result);
            raw.close(); peer.close();
        }
    }

    @Test void lateCompletionsLeaveFinalCountsAndNotificationIntact() {
        var seen = new java.util.ArrayList<SpliceProgress>();
        var tap = new SpliceProgressTap(SpliceUnit.Direction.A_TO_B, seen::add, Runnable::run, () -> {});
        tap.bytes(3);
        tap.datagram(5);
        tap.finish();
        tap.bytes(1);
        tap.datagram(2);
        tap.finish();
        assertTrue(tap.delivered().isDone());
        assertEquals(3, tap.bytes());
        assertEquals(5, tap.datagramBytes());
        assertEquals(3, seen.size());
        assertEquals(new SpliceProgress(SpliceUnit.Direction.A_TO_B, 3, 5, true), seen.getLast());
    }

    /**
     * Completion is target acceptance: copies the target session sends again on another pipe
     * (redundant copies, the same layer as reinjection) arrive once and count once.
     */
    @Test void copiesSentAgainBelowTheTargetCountOnce() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            ZmuxConfig mp = ZmuxConfig.builder().eventLoops(loops).sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(4)))
                    .pipeAuth(PipeAuth.psk(new byte[32]).withEndToEnd()).noProbation().build();
            try (var left = Pair.memory(config(loops)); ZmuxListener l = Zmux.listen(NetworkTest.any(), ListenerConfig.of(mp))) {
                Future<ZmuxSession> sf = ex.submit((java.util.concurrent.Callable<ZmuxSession>) l::accept);
                ZmuxSession c = Zmux.connect(l.localAddress(), mp);
                ZmuxSession s = sf.get(GUARD, TimeUnit.SECONDS);
                c.addPipe(l.localAddress(), PipeOptions.defaults());
                SessionTestSupport.await(c, () -> c.stats().pipesActive() == 2);
                var endpoint = left.client().openStream();
                endpoint.write(new byte[] {7});
                var a = left.server().acceptStream(Duration.ofSeconds(GUARD));
                var b = c.openStream();
                b.setRedundant(true);
                var seen = new Recorder();
                var splice = Zmux.splice(a, b, SpliceOptions.builder().progress(seen).build()).toCompletableFuture();
                byte[] data = new byte[1 << 20];
                Future<Integer> in = ex.submit(() -> {
                    ZmuxStream r = s.acceptStream();
                    int n = SessionTest.readAll(r).length;
                    r.finish();
                    return n;
                });
                endpoint.write(data); endpoint.finish();
                assertEquals(data.length + 1, in.get(GUARD, TimeUnit.SECONDS));
                SessionTestSupport.await(c, () -> c.stats().bytesRedundant() > 0);
                assertEquals(0, SessionTest.readAll(endpoint).length);
                var result = splice.get(GUARD, TimeUnit.SECONDS).aToB();
                assertEquals(data.length + 1, result.bytes(), "each byte once, whatever was sent again");
                Recorder.check(List.copyOf(seen.aToB), result);
                endpoint.close();
                c.close(); s.close(); c.awaitClosed(); s.awaitClosed();
            }
        }
    }

    /** P-CAPSULE-FALLBACK, P-DROP: converted datagrams count their payload when the capsule is written, a dropped one never. */
    @Test void fallbackCapsulesCountTheirPayloadOnly() throws Exception {
        try (EventLoops loops = EventLoops.create(3);
             var left = Pair.memory(ZmuxConfig.builder().eventLoops(loops).enableDatagrams(true).build());
             var right = Pair.memory(config(loops))) {
            var endpoint = PacketStream.open(left.client(), PacketStreamTest.HELLO, PacketStream.Options.defaults());
            ZmuxStream a = left.server().acceptStream(Duration.ofSeconds(GUARD));
            ZmuxStream b = right.client().openStream(PacketStreamTest.HELLO); b.flush();
            var seen = new Recorder();
            var splice = Zmux.splicePackets(a, b, SpliceOptions.builder().progress(seen).build()).toCompletableFuture();
            var destination = PacketStream.of(right.server().acceptStream(Duration.ofSeconds(GUARD)));
            for (int i = 0; i < 3; i++) endpoint.send(i, ByteBuffer.wrap(new byte[] {1, 2, 3, 4, 5}));
            for (int i = 0; i < 3; i++) assertNotNull(destination.receive(Duration.ofSeconds(GUARD)));
            endpoint.close();
            assertNull(destination.receive(Duration.ofSeconds(GUARD)));
            destination.close();
            var result = splice.get(GUARD, TimeUnit.SECONDS).aToB();
            assertEquals(15, result.datagramBytes());
            assertEquals(3, result.datagramsAsCapsules());
            assertEquals(0, result.bytes(), "a fallback capsule's bytes are datagram bytes only");
            var forward = List.copyOf(seen.aToB);
            Recorder.check(forward, result);
            for (var p : forward) assertEquals(0, p.datagramBytes() % 5, "whole capsules only");
        }
    }
}
