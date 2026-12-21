package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.internal.core.CoreProbe;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The stream datagram-bytes limit and the stream credit maximum. */
@Timeout(30)
class StreamLimitsTest {
    static void await(java.util.function.BooleanSupplier done) throws InterruptedException {
        for (long end = System.nanoTime() + 5_000_000_000L; !done.getAsBoolean(); Thread.sleep(5))
            assertTrue(System.nanoTime() < end, "timed out");
    }

    private static Pair pair(EventLoops loops, UnaryOperator<ZmuxConfig.Builder> server) throws Exception {
        var c = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true).build();
        return Pair.memory(c, server.apply(ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)).build(), io.zmux.carrier.Framing.BYTE_STREAM);
    }

    @Test void endedHandlesReturnStreamCredit() throws Exception {
        try (EventLoops loops = EventLoops.create(2);
             var p = pair(loops, b -> b.maxIncomingStreams(1))) {
            var held = new java.util.ArrayList<ZmuxStream>();
            var buf = ByteBuffer.allocate(1);
            for (int i = 0; i < 12; i++) {
                var out = p.client().openBi();
                held.add(out);
                out.write(new byte[] {(byte) i});
                out.finish();
                var in = p.server().acceptBi();
                held.add(in);
                assertEquals(1, in.read(buf.clear()));
                assertEquals(i, buf.get(0));
                assertEquals(-1, in.read(buf.clear()));
                in.finish();
                assertEquals(-1, out.read(buf.clear()));
            }
            for (var stream : held) {
                assertEquals(1, stream.stats().bytesRead() + stream.stats().bytesWritten());
                stream.close();
            }
        }
    }

    @Test void peerStopAndResetReturnCreditWithoutClosingTheHandle() throws Exception {
        try (var loops = EventLoops.create(1); var p = pair(loops, b -> b.maxIncomingStreams(1))) {
            var a = p.client().openBi();
            a.flush();
            var b = p.server().acceptBi();
            a.stop(9);
            a.reset(7);
            var buf = ByteBuffer.allocate(1);
            assertEquals(7, assertThrows(StreamResetException.class, () -> b.read(buf)).code());
            SessionTestSupport.await(p.server(), () -> b.st.released() != null);
            assertEquals(9, assertThrows(StreamStoppedException.class, b::finish).code());
            assertEquals(7, assertThrows(StreamResetException.class, () -> b.read(buf)).code());
            p.client().openBi().close();
        }
    }

    @Test void retainedHandleKeepsOutcomesSettingsAndQueuedDatagrams() throws Exception {
        try (var loops = EventLoops.create(1); var p = pair(loops, b -> b)) {
            var a = p.client().openBi();
            a.write(new byte[] {1});
            var b = p.server().acceptBi();
            a.trySendDatagram(3, ByteBuffer.wrap(new byte[] {2}));
            SessionTestSupport.await(p.server(), () -> b.stats().datagramsReceived() == 1);
            a.finish();
            var buf = ByteBuffer.allocate(1);
            assertEquals(1, b.read(buf));
            assertEquals(-1, b.readAsync(buf.clear()).get());
            b.finishAsync().get();
            assertEquals(-1, a.read(buf.clear()));
            SessionTestSupport.await(p.server(), () -> b.st.released() != null);

            assertEquals(-1, b.read(buf.clear()));
            b.finish();
            assertThrows(StreamClosedException.class, () -> b.write(new byte[] {4}));
            var priority = new Priority(1, false);
            b.setPriority(priority);
            b.setPeerPriority(priority);
            b.setScheduler(Scheduler.AFFINITY);
            b.setRedundant(true);
            b.setReceiveWindow(4096, 8192);
            b.setSendBuffer(65536);
            var options = DatagramSendOptions.builder().urgent(true).build();
            b.setDatagramDefaults(options);
            b.setDatagramReceiveLifetime(Duration.ZERO);
            assertEquals(priority, b.priority());
            assertEquals(priority, b.peerPriority().orElseThrow());
            assertEquals(Scheduler.AFFINITY, b.scheduler().orElseThrow());
            assertTrue(b.redundant().orElseThrow());
            assertEquals(new ReceiveWindow(4096, 8192), b.receiveWindow());
            assertEquals(65536, b.sendBuffer());
            assertEquals(options, b.st.datagramDefaults());
            assertEquals(0, b.st.datagramReceiveLifetime());
            assertArrayEquals(new byte[] {2}, b.receiveDatagram().payload());
            assertEquals(1, b.stats().datagramBytesReceived());
            assertEquals(1, b.stats().bytesRead());
        }
    }

    /** Under a receive limiter that admits nothing, the datagrams awaiting it keep the stream's bounds. */
    @Test void datagramsAwaitingTheLimiterKeepTheStreamsBounds() throws Exception {
        // The receive hook takes one datagram at a time; holding its answer keeps the rest awaiting it.
        var answer = new java.util.concurrent.CountDownLatch(1);
        io.zmux.helper.Limiter never = new io.zmux.helper.Limiter() {
            @Override public java.util.concurrent.CompletionStage<Long> acquire(long min, long max) { return new java.util.concurrent.CompletableFuture<>(); }
            @Override public long tryAcquire(long min, long max) {
                try { answer.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                return 0;
            }
            @Override public void refund(long bytes) { }
        };
        try (EventLoops loops = EventLoops.create(2);
             var p = pair(loops, b -> b.datagram(b.datagram().toBuilder().streamQueue(32).streamReceiveBytes(16 << 10).limiter(new io.zmux.helper.DatagramLimiter(null, never)).build()))) {
            var st = p.client().openBi(Preamble.EMPTY);
            st.write(new byte[] {0});
            var in = p.server().acceptBi(Duration.ofSeconds(5));
            for (int i = 0; i < 10; i++) st.trySendDatagram(0, ByteBuffer.wrap(new byte[4 << 10]), DatagramSendOptions.INHERIT);
            await(() -> {
                try { return in.stats().datagramsDroppedRecv() >= 6; } catch (java.io.IOException e) { throw new AssertionError(e); }
            });
            // The ten have arrived once the session counted them all as received.
            await(() -> p.server().stats().datagramsReceived() >= 10);
            assertEquals(6, in.stats().datagramsDroppedRecv(), "four of 4 KiB stay within 16 KiB");
            answer.countDown();
        }
    }

    @Test void theStreamDatagramBoundsAreValidated() {
        var b = ZmuxConfig.builder();
        assertThrows(IllegalArgumentException.class, () -> b.datagram(b.datagram().toBuilder().streamReceiveBytes(-1).build()));
        assertEquals(java.util.OptionalLong.of(512 << 10), b.datagram(b.datagram().toBuilder().streamReceiveBytes(0).build()).build().datagram().streamReceiveBytes(), "0: the default");
        assertThrows(IllegalArgumentException.class, () -> b.datagram(b.datagram().toBuilder().streamQueue(-1).build()));
        assertEquals(java.util.OptionalInt.of(32), b.datagram(b.datagram().toBuilder().streamQueue(0).build()).build().datagram().streamQueue(), "0: the default");
        assertEquals(java.util.OptionalInt.of(5), b.datagram(b.datagram().toBuilder().streamQueue(5).build()).build().datagram().streamQueue());
        var unbounded = b.datagram(b.datagram().toBuilder().noStreamQueue().build()).build();
        assertEquals(java.util.OptionalInt.empty(), unbounded.datagram().streamQueue());
        assertEquals(Integer.MAX_VALUE, unbounded.toCore(io.zmux.internal.core.CoreConfig.Role.INITIATOR,
                io.zmux.internal.core.CoreConfig.Role.INITIATOR).datagramStreamQueue(), "no per-stream entry bound");
        assertEquals(java.util.OptionalLong.empty(), b.datagram(b.datagram().toBuilder().noStreamReceiveBytes().build()).build().datagram().streamReceiveBytes());
        assertEquals(java.util.OptionalLong.of(4096), b.datagram(b.datagram().toBuilder().streamReceiveBytes(4096).build()).build().datagram().streamReceiveBytes());
        assertEquals(512 << 10, ZmuxConfig.DEFAULT_DATAGRAM_STREAM_BYTES);
    }

    @Test void theStreamCreditMaximumIsBatchedAtBootstrapAndRaisedExplicitly() throws Exception {
        long max = Zmux.MAX_STREAM_CREDIT;
        assertEquals(1L << 60, max);
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().maxIncomingStreams(max + 1));
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().maxIncomingUniStreams(max + 1));
        try (EventLoops loops = EventLoops.create(2)) {
            try (var p = pair(loops, b -> b.memoryBudget(MemoryBudget.unlimited()).maxIncomingStreams(max).maxIncomingUniStreams(max))) {
                // The bootstrap funds one quarter of the default 256 KiB window per kind, even without a cap.
                assertEquals(128, CoreProbe.peerStreamCredit(p.client().core, true));
                assertEquals(256, CoreProbe.peerStreamCredit(p.client().core, false));
            }
            try (var p = pair(loops, b -> b.memoryBudget(MemoryBudget.unlimited()).maxIncomingUniStreams(16))) {
                assertThrows(IllegalArgumentException.class, () -> p.server().tuning().raiseIncomingStreams(max + 1, 0));
                assertThrows(IllegalArgumentException.class, () -> p.server().tuning().raiseIncomingStreams(0, max + 1));
                p.server().tuning().raiseIncomingStreams(max, max);
                // A stream record ordered after the queued MAX_STREAMS frames signals delivery.
                try (var outgoing = p.server().openBi(Preamble.EMPTY)) {
                    outgoing.write(ByteBuffer.wrap(new byte[] {7}));
                    try (var incoming = p.client().acceptBi()) {
                        assertEquals(1, incoming.read(ByteBuffer.allocate(1)));
                    }
                }
                assertEquals(max, CoreProbe.peerStreamCredit(p.client().core, true));
                assertEquals(max, CoreProbe.peerStreamCredit(p.client().core, false));
            }
        }
    }
}
