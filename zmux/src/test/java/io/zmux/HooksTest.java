package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.helper.Limiter;
import io.zmux.helper.LimitedStreams;
import java.io.*;
import java.nio.ByteBuffer;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class HooksTest {
    static class Budget implements Limiter {
        final AtomicLong charged = new AtomicLong();
        /** Net bytes taken: allowances handed out minus what came back. */
        @Override public CompletionStage<Long> acquire(long min, long max) { long n = Math.min(max, 2); charged.addAndGet(n); return CompletableFuture.completedFuture(n); }
        @Override public long tryAcquire(long min, long max) { assertFalse(io.zmux.internal.loop.SessionHost.onHostThread()); long n = max <= 4 ? max : 0; charged.addAndGet(n); return n; }
        @Override public void refund(long bytes) { assertFalse(io.zmux.internal.loop.SessionHost.onHostThread()); charged.addAndGet(-bytes); }
    }

    @Test void streamWrappersChargeOnlyForwardedBytesAndDoNotBypassLimits() throws Exception {
        Budget budget = new Budget();
        var out = new ByteArrayOutputStream();
        var limited = LimitedStreams.output(out, budget);
        limited.write(new byte[] {1,2,3,4,5});
        assertEquals(5, budget.charged.get());
        var input = LimitedStreams.input(new ByteArrayInputStream(out.toByteArray()), budget);
        assertEquals(2, input.skip(2));
        var forwarded = new ByteArrayOutputStream();
        assertEquals(3, input.transferTo(forwarded));
        assertArrayEquals(new byte[] {3,4,5}, forwarded.toByteArray());
        assertEquals(10, budget.charged.get());
        var waiting = new CompletableFuture<CompletableFuture<Long>>();
        Limiter paused = new Limiter() {
            @Override public CompletionStage<Long> acquire(long min, long max) {
                var f = new CompletableFuture<Long>(); waiting.complete(f); return f;
            }
            @Override public long tryAcquire(long min, long max) { return 0; }
            @Override public void refund(long n) { fail("a cancelled wait took nothing"); }
        };
        Thread thread = Thread.ofVirtual().start(() -> assertThrows(InterruptedIOException.class,
                () -> LimitedStreams.input(new ByteArrayInputStream(new byte[] {1}), paused).read()));
        var permit = waiting.get(30, TimeUnit.SECONDS);
        thread.interrupt(); thread.join(5000);
        assertFalse(thread.isAlive()); assertTrue(permit.isCancelled());
    }

    @Test void permitsRefundUnusedBytesAndAreCancelSafe() throws Exception {
        var budget = new SpliceTest.FixedBudget(10);
        try (var p = io.zmux.helper.Permit.tryAcquire(budget, 1, 2)) {
            assertEquals(2, p.size()); assertEquals(8, budget.left());
            p.consume(1);
        }
        assertEquals(9, budget.left());
        try (var p = io.zmux.helper.Permit.acquire(budget, 1, 4).toCompletableFuture().get()) { assertEquals(4, p.size()); }
        assertEquals(9, budget.left());
        assertFalse(io.zmux.helper.Permit.police(budget, 10)); assertEquals(9, budget.left());
        assertTrue(io.zmux.helper.Permit.police(budget, 9)); assertEquals(0, budget.left());
        var waiting = io.zmux.helper.Permit.acquire(budget, 5, 5).toCompletableFuture();
        assertTrue(waiting.cancel(true));
        budget.refund(9); // the cancelled wait takes nothing
        assertEquals(9, budget.left());
    }

    /** Records the arguments the limiter sees; grants what grant says. */
    static final class Recording implements Limiter {
        final java.util.List<long[]> calls = new java.util.concurrent.CopyOnWriteArrayList<>();
        final AtomicLong refunded = new AtomicLong();
        volatile java.util.function.LongUnaryOperator grant = max -> max;
        volatile RuntimeException fail;
        @Override public CompletionStage<Long> acquire(long min, long max) {
            calls.add(new long[] {min, max});
            if (fail != null) throw fail;
            return CompletableFuture.completedFuture(grant.applyAsLong(max));
        }
        @Override public long tryAcquire(long min, long max) {
            calls.add(new long[] {min, max});
            if (fail != null) throw fail;
            return grant.applyAsLong(max);
        }
        @Override public void refund(long n) {
            refunded.addAndGet(n);
            if (fail != null) throw fail;
        }
    }

    @Test void permitClampsArgumentsAndAppliesTheFailureRules() throws Exception {
        var l = new Recording();
        // max <= 0 takes nothing without a call; min < 1 is 1; min > max is max.
        assertTrue(io.zmux.helper.Permit.acquire(l, 5, 0).toCompletableFuture().get().isEmpty());
        assertTrue(io.zmux.helper.Permit.tryAcquire(l, 1, -3).isEmpty());
        assertTrue(l.calls.isEmpty());
        assertEquals(5, io.zmux.helper.Permit.acquire(l, 0, 5).toCompletableFuture().get().size());
        assertArrayEquals(new long[] {1, 5}, l.calls.getFirst());
        assertEquals(4, io.zmux.helper.Permit.tryAcquire(l, 9, 4).size());
        assertArrayEquals(new long[] {4, 4}, l.calls.get(1));
        assertEquals(Long.MAX_VALUE, io.zmux.helper.Permit.tryAcquire(l, -1, Long.MAX_VALUE).size());
        assertArrayEquals(new long[] {1, Long.MAX_VALUE}, l.calls.get(2));
        // A unit granted (n, n) below n (a burst) passes whole and stays taken.
        l.grant = max -> 2;
        assertTrue(io.zmux.helper.Permit.police(l, 10));
        assertTrue(io.zmux.helper.Permit.police(l, 0), "an empty unit passes");
        assertEquals(4, l.calls.size(), "without a call");
        // An invalid grant: acquire fails the operation, tryAcquire takes nothing; a positive one is refunded.
        l.grant = max -> max + 1;
        var invalid = assertThrows(ExecutionException.class, () -> io.zmux.helper.Permit.acquire(l, 1, 3).toCompletableFuture().get());
        assertInstanceOf(CallbackFailedException.class, invalid.getCause());
        assertEquals(4, l.refunded.get());
        assertTrue(io.zmux.helper.Permit.tryAcquire(l, 3, 3).isEmpty());
        assertEquals(8, l.refunded.get());
        l.grant = max -> 0;
        assertInstanceOf(CallbackFailedException.class, assertThrows(ExecutionException.class,
                () -> io.zmux.helper.Permit.acquire(l, 1, 3).toCompletableFuture().get()).getCause());
        assertFalse(io.zmux.helper.Permit.police(l, 3));
        // A throwing limiter: acquire fails, tryAcquire counts as nothing taken, refund failures are ignored.
        l.grant = max -> max;
        l.fail = new IllegalStateException("broken");
        var thrown = assertThrows(ExecutionException.class, () -> io.zmux.helper.Permit.acquire(l, 1, 3).toCompletableFuture().get());
        assertSame(l.fail, thrown.getCause().getCause());
        assertTrue(io.zmux.helper.Permit.tryAcquire(l, 1, 3).isEmpty());
        assertFalse(io.zmux.helper.Permit.police(l, 3));
        io.zmux.helper.Permit.refund(l, 5);
        io.zmux.helper.Permit.refund(l, 0);
        assertEquals(13, l.refunded.get(), "refunds of 0 are not passed on");
    }

    @Test void permitsSharingALimiterNeverOverGrant() throws Exception {
        var budget = new SpliceTest.FixedBudget(10000);
        AtomicLong used = new AtomicLong();
        try (var tasks = Executors.newVirtualThreadPerTaskExecutor()) {
            var all = new java.util.ArrayList<Future<?>>();
            for (int t = 0; t < 8; t++) {
                int id = t;
                all.add(tasks.submit(() -> {
                    for (int i = 0; i < 2000; i++) {
                        try (var p = id % 2 == 0 ? io.zmux.helper.Permit.tryAcquire(budget, 1, 7)
                                : io.zmux.helper.Permit.acquire(budget, 3, 3).toCompletableFuture().get(5, TimeUnit.SECONDS)) {
                            assertTrue(budget.left() >= 0);
                            // Waiters only borrow; pollers keep one byte each until 9000 are used, so waiters are always served.
                            long take = id % 2 == 0 && used.get() < 9000 ? Math.min(p.size(), 1) : 0;
                            p.consume(take); used.addAndGet(take);
                        }
                    }
                    return null;
                }));
            }
            for (var f : all) f.get(20, TimeUnit.SECONDS);
        }
        assertTrue(budget.lowest >= 0);
        assertEquals(10000, budget.left() + used.get(), "grants minus refunds equal what was used");
    }

    @Test void interruptedOutputReportsAllCompletedChunks() throws Exception {
        Budget budget = new Budget();
        AtomicInteger writes = new AtomicInteger();
        try (var limited = LimitedStreams.output(new OutputStream() {
            @Override public void write(int b) { }
            @Override public void write(byte[] bytes, int off, int len) throws IOException {
                if (writes.incrementAndGet() == 2) {
                    InterruptedIOException e = new InterruptedIOException("partial"); e.bytesTransferred = 1; throw e;
                }
            }
        }, budget)) {
            var error = assertThrows(InterruptedIOException.class, () -> limited.write(new byte[5]));
            assertEquals(3, error.bytesTransferred); assertEquals(3, budget.charged.get());
        }
        AtomicInteger asks = new AtomicInteger();
        Budget cancelled = new Budget() {
            @Override public CompletionStage<Long> acquire(long min, long max) {
                if (asks.incrementAndGet() == 1) { charged.addAndGet(2); return CompletableFuture.completedFuture(2L); }
                Thread.currentThread().interrupt(); return new CompletableFuture<>();
            }
        };
        try {
            var error = assertThrows(InterruptedIOException.class, () -> LimitedStreams.output(new ByteArrayOutputStream(), cancelled).write(new byte[5]));
            assertEquals(2, error.bytesTransferred); assertEquals(2, cancelled.charged.get());
        } finally { boolean unused = Thread.interrupted(); }
    }

    @Test void datagramLimitersRunOffLoopAndChargeAcceptedPayloads() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            Budget send = new Budget(), receive = new Budget();
            ZmuxConfig cc = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                    .datagram(DatagramConfig.builder().limiter(new io.zmux.helper.DatagramLimiter(send, null)).build()).build();
            ZmuxConfig sc = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                    .datagram(DatagramConfig.builder().limiter(new io.zmux.helper.DatagramLimiter(null, receive)).build()).build();
            try (ZmuxListener listener = Zmux.listener(ListenerConfig.of(sc)).serve(NetworkTest.any())) {
                var accepted = ex.submit((Callable<ZmuxSession>)listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cc); var s = accepted.get();
                assertEquals(DatagramDroppedException.Reason.LIMITER, assertThrows(DatagramDroppedException.class,
                        () -> c.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[5]), DatagramSendOptions.INHERIT), "a limiter drop is reported").reason());
                c.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[] {1,2,3}), DatagramSendOptions.INHERIT);
                assertArrayEquals(new byte[] {1,2,3}, s.datagrams().receiveDatagram());
                assertEquals(3, receive.charged.get());
                assertEquals(3, send.charged.get());
                assertEquals(1, c.stats().datagramsDroppedSend());
                var stream = c.openBi(Preamble.EMPTY);
                stream.write(new byte[] {1});
                var remote = s.acceptBi();
                stream.trySendDatagram(1 << 20, ByteBuffer.wrap(new byte[] {9,8}), DatagramSendOptions.INHERIT);
                StreamDatagram datagram = remote.receiveDatagram();
                assertEquals(1 << 20, datagram.context());
                assertArrayEquals(new byte[] {9,8}, datagram.payload());
                assertEquals(5, receive.charged.get());
                assertEquals(5, send.charged.get());
                stream.close(); remote.close(); c.close(); s.close(); c.awaitClosed(); s.awaitClosed();
            }
            Leaks.none(loops);
        }
    }

    @Test void aFailingDatagramLimiterDropsTheDatagramAndLeavesTheSessionUsable() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            var failing = new io.zmux.helper.Limiter() {
                final AtomicInteger calls = new AtomicInteger();
                @Override public java.util.concurrent.CompletionStage<Long> acquire(long min, long max) { return java.util.concurrent.CompletableFuture.completedFuture(max); }
                @Override public long tryAcquire(long min, long max) {
                    // The first datagram of the direction throws, the second grants beyond max, the rest pass.
                    return switch (calls.incrementAndGet()) { case 1 -> throw new IllegalStateException("limiter broke"); case 2 -> max + 1; default -> max; };
                }
                @Override public void refund(long n) { }
            };
            var failingReceive = new io.zmux.helper.Limiter() {
                final AtomicInteger calls = new AtomicInteger();
                @Override public java.util.concurrent.CompletionStage<Long> acquire(long min, long max) { return java.util.concurrent.CompletableFuture.completedFuture(max); }
                @Override public long tryAcquire(long min, long max) { if (calls.incrementAndGet() == 1) throw new IllegalStateException("limiter broke"); return max; }
                @Override public void refund(long n) { }
            };
            ZmuxConfig cc = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                    .datagram(DatagramConfig.builder().limiter(new io.zmux.helper.DatagramLimiter(failing, null)).build()).build();
            ZmuxConfig sc = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                    .datagram(DatagramConfig.builder().limiter(new io.zmux.helper.DatagramLimiter(null, failingReceive)).build()).build();
            try (ZmuxListener listener = Zmux.listener(ListenerConfig.of(sc)).serve(NetworkTest.any())) {
                var accepted = ex.submit((Callable<ZmuxSession>)listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cc); var s = accepted.get();
                assertEquals(DatagramDroppedException.Reason.LIMITER, assertThrows(DatagramDroppedException.class,
                        () -> c.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[] {1}), DatagramSendOptions.INHERIT), "a throwing limiter drops the datagram").reason());
                assertEquals(DatagramDroppedException.Reason.LIMITER, assertThrows(DatagramDroppedException.class,
                        () -> c.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[] {2}), DatagramSendOptions.INHERIT), "an invalid grant drops the datagram").reason());
                assertEquals(2, c.stats().datagramsDroppedSend());
                // The receiving limiter throws on the first datagram that arrives: it is dropped, the next is delivered.
                c.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[] {3}), DatagramSendOptions.INHERIT);
                c.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[] {4}), DatagramSendOptions.INHERIT);
                assertArrayEquals(new byte[] {4}, s.datagrams().receiveDatagram());
                assertEquals(1, s.stats().datagramsDroppedLimit());
                c.close(); s.close(); c.awaitClosed(); s.awaitClosed();
            }
            Leaks.none(loops);
        }
    }

    /** A grant taken for a received datagram goes back when the session ended before it could take the answer. */
    @Test void aReceiveGrantIsRefundedWhenTheSessionEndedBeforeTheAnswerWasPosted() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch entered = new CountDownLatch(1), go = new CountDownLatch(1);
            var refunded = new CompletableFuture<Long>();
            var receive = new io.zmux.helper.Limiter() {
                @Override public java.util.concurrent.CompletionStage<Long> acquire(long min, long max) { return CompletableFuture.completedFuture(max); }
                @Override public long tryAcquire(long min, long max) {
                    entered.countDown();
                    try { go.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    return max;
                }
                @Override public void refund(long n) { refunded.complete(n); }
            };
            ZmuxConfig cc = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true).build();
            ZmuxConfig sc = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                    .datagram(DatagramConfig.builder().limiter(new io.zmux.helper.DatagramLimiter(null, receive)).build()).build();
            try (ZmuxListener listener = Zmux.listener(ListenerConfig.of(sc)).serve(NetworkTest.any())) {
                var accepted = ex.submit((Callable<ZmuxSession>)listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cc); var s = accepted.get();
                c.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[] {1, 2, 3}), DatagramSendOptions.INHERIT);
                assertTrue(entered.await(5, TimeUnit.SECONDS), "the limiter was asked for the received datagram");
                s.close(); s.awaitClosed(); c.close(); c.awaitClosed();
                go.countDown(); // granted after the session is gone
                assertEquals(3L, refunded.get(30, TimeUnit.SECONDS));
            }
        }
    }

    @Test void tracerIsSerialBoundedAndCannotBlockItsOwnSession() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1), closed = new CountDownLatch(1);
            AtomicLong dropped = new AtomicLong(); AtomicBoolean blocked = new AtomicBoolean();
            AtomicReference<ZmuxSession> ref = new AtomicReference<>(); AtomicReference<SessionId> seen = new AtomicReference<>();
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .hooks(Hooks.builder().tracer(new Tracer() {
                        @Override public void established(SessionId session) {
                            seen.set(session);
                            entered.countDown();
                            try { assertTrue(release.await(5, TimeUnit.SECONDS)); } catch (InterruptedException e) { throw new AssertionError(e); }
                            assertThrows(IllegalStateException.class, () -> ref.get().observation().ping()); blocked.set(true);
                        }
                        @Override public void dropped(SessionId session, long n) { if (!session.equals(seen.get())) return; dropped.addAndGet(n); throw new IllegalArgumentException("failed loss notification"); }
                        @Override public void closed(SessionId session, SessionError error) { if (session.equals(seen.get())) closed.countDown(); }
                    }).build()).build();
            // Trace only the client, so both contexts cannot wait on the same gate.
            var serverConfig = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()).build();
            try (ZmuxListener listener = Zmux.listener(ListenerConfig.of(serverConfig)).serve(NetworkTest.any())) {
                var accepted = ex.submit((Callable<ZmuxSession>)listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); ref.set(c); var s = accepted.get();
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var pipe = c.pipes().getFirst();
                // More changes than the tracer's backlog holds (256), while its first call is blocked.
                for (int i=0; i<300; i++) pipe.update(PipeUpdate.builder().sendPriority(i + 1).build());
                assertTrue(c.observation().ping().toNanos() > 0);
                release.countDown();
                c.close(); s.close(); c.awaitClosed(); s.awaitClosed();
                assertTrue(closed.await(5, TimeUnit.SECONDS));
                assertTrue(blocked.get()); assertTrue(dropped.get() > 0);
                assertEquals(c.id(), seen.get(), "the tracer names its session"); assertNotEquals(c.id(), s.id());
            } finally { release.countDown(); }
        }
    }
}
