package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.*;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The partial and non-waiting forms: tryWrite, a timed-out writeAsync, sendWait, tryOpenBi and tryOpenUni. */
@Timeout(30)
class NonBlockingCallsTest {
    static final int WINDOW = 64 << 10;

    static ZmuxConfig small(EventLoops loops) {
        return smallBuilder(loops, ZmuxConfig.DEFAULT_SEND_BUFFER).build();
    }

    static ZmuxConfig.Builder smallBuilder(EventLoops loops, long sendBuffer) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                .windows(Windows.builder().initialStreamReceiveWindow(WINDOW).maxStreamReceiveWindow(WINDOW).sendBuffer(sendBuffer).build())
                .enableDatagrams(true);
    }

    @Test void tryWriteTakesWhatFitsAndAdvancesTheBuffer() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(small(loops))) {
            var s = pair.client().openBi(Preamble.EMPTY);
            ByteBuffer src = ByteBuffer.allocate(64 << 20);
            int n = s.tryWrite(src);
            assertTrue(n > 0 && n < src.capacity(), "took " + n);
            assertEquals(n, src.position());
            assertEquals(0, s.tryWrite(ByteBuffer.allocate(0)));
        }
    }

    @Test void timedOutWriteAsyncReportsItsPrefix() throws Exception {
        var clock = new ManualClock();
        try (var loops = EventLoops.create(1);
             var pair = Pair.memory(ZmuxConfig.builder()
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                     .windows(Windows.builder().initialStreamReceiveWindow(WINDOW).maxStreamReceiveWindow(WINDOW).sendBuffer(WINDOW).build()).build())) {
            var s = pair.client().openBi(Preamble.EMPTY);
            Duration bound = Duration.ofMinutes(1);
            s.setWriteTimeout(bound);
            ByteBuffer src = ByteBuffer.allocate(2 << 20);
            var written = s.writeAsync(src);
            assertTrue(src.position() > 0 && src.hasRemaining(), "the first attempt copied a prefix");
            expireWrite(pair.client(), bound);
            var e = assertThrows(ExecutionException.class, () -> written.get(20, TimeUnit.SECONDS));
            var timeout = assertInstanceOf(SocketTimeoutException.class, e.getCause());
            assertEquals(src.position(), timeout.bytesTransferred);
            assertTrue(timeout.bytesTransferred > 0 && timeout.bytesTransferred < src.capacity());
        }
    }

    @Test void aWriteDeadlineFiringDuringTheAttemptSettlesItsPrefixWhenItWaits() throws Exception {
        var clock = new ManualClock();
        try (var loops = EventLoops.create(1);
             var pair = Pair.memory(smallBuilder(loops, WINDOW).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build())) {
            var stream = pair.client().openBi(Preamble.EMPTY);
            var entered = new CompletableFuture<Void>();
            var resume = new CompletableFuture<Void>();
            var ownerHeld = new CompletableFuture<Void>();
            var releaseOwner = new CompletableFuture<Void>();
            var bound = Duration.ofMinutes(1);
            var src = ByteBuffer.allocate(2 << 20);
            var write = CompletableFuture.supplyAsync(() -> stream.out.writeAsync(src, null, null,
                    ZmuxSession.until(bound), null, 0, () -> {
                        entered.complete(null);
                        resume.join();
                        return true;
                    }), Thread::startVirtualThread);
            try {
                entered.get(20, TimeUnit.SECONDS);
                expireWrite(pair.client(), bound);
                // Keep the owner from granting more lease and handing the write to the
                // completion thread while the first attempt is publishing its waiter.
                pair.client().driver.loop().execute(() -> {
                    ownerHeld.complete(null);
                    releaseOwner.join();
                });
                ownerHeld.get(20, TimeUnit.SECONDS);
                resume.complete(null);
                var operation = write.get(20, TimeUnit.SECONDS);
                assertTrue(operation.isDone(), "the expired operation must settle on its first wait");
                assertInstanceOf(SocketTimeoutException.class, operation.outcome());
                assertTrue(src.position() > 0 && src.hasRemaining());
                assertEquals(src.position(), io.zmux.internal.loop.SendLane.written(operation));
            } finally {
                resume.complete(null);
                releaseOwner.complete(null);
            }
        }
    }

    private static void expireWrite(ZmuxSession session, Duration bound) throws Exception {
        // The deadline is registered through the session mailbox. Order the timer turn after it.
        SessionTestSupport.awaitOwners(session);
        session.driver.loop().advanceTimersForTests(bound.toNanos()).get(20, TimeUnit.SECONDS);
    }

    @Test void tryOpenFailsWithoutCreditInsteadOfWaiting() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var ccfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var scfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).maxIncomingStreams(4).maxIncomingUniStreams(4).build();
            try (var pair = Pair.memory(ccfg, scfg, Framing.BYTE_STREAM)) {
                var c = pair.client();
                // The peer's credit arrives with its transport parameters.
                var held = new ArrayList<AutoCloseable>(); // An unreachable handle releases its stream, and with it the credit.
                var first = c.openBi(Preamble.EMPTY);
                held.add(first);
                first.write(new byte[1]); first.flush();
                held.add(pair.server().acceptBi(Duration.ofSeconds(5)));
                for (int i = 1; i < 4; i++) {
                    var stream = c.tryOpenBi(Preamble.EMPTY);
                    held.add(stream);
                    stream.flush();
                }
                assertThrows(StreamLimitException.class, () -> c.tryOpenBi(Preamble.EMPTY));
                for (int i = 0; i < 4; i++) {
                    var stream = c.tryOpenUni(Preamble.EMPTY);
                    held.add(stream);
                    stream.flush();
                }
                assertThrows(StreamLimitException.class, () -> c.tryOpenUni(Preamble.EMPTY));
                for (var stream : held) stream.close();
            }
        }
    }

    /** A writer that holds every completion while closed. */
    static final class Gate {
        final List<Runnable> held = new ArrayList<>();
        final CompletableFuture<Void> writeHeld = new CompletableFuture<>();
        private boolean closed;
        final CompletableFuture<Void> writerTerminated = new CompletableFuture<>();

        private interface ObservedWriter extends PipeWriter, io.zmux.internal.spi.AdapterPorts.ReleasingHalf {}

        PipeIo wrap(PipeIo io) {
            PipeWriter w = io.writer();
            return io.withHalves(io.reader(), new ObservedWriter() {
                @Override public java.util.concurrent.CompletionStage<Void> released() {
                    return ((io.zmux.internal.spi.AdapterPorts.ReleasingHalf) w).released();
                }
                @Override public void write(OutboundBatch batch, Completion done) {
                    w.write(batch, new Completion() {
                        @Override public void completed() {
                            synchronized (Gate.this) {
                                if (closed) {
                                    held.add(done::completed);
                                    writeHeld.complete(null);
                                    return;
                                }
                            }
                            done.completed();
                        }
                        @Override public void failed(Throwable cause) { done.failed(cause); }
                    });
                }
                @Override public OptionalLong unsent() { return w.unsent(); }
                @Override public void close() {
                    w.close();
                    writerTerminated.complete(null);
                }
                @Override public void abort(Throwable cause) {
                    w.abort(cause);
                    writerTerminated.completeExceptionally(cause);
                }
            });
        }

        synchronized void holdCompletions() { closed = true; }

        void open() {
            List<Runnable> go;
            synchronized (this) { closed = false; go = new ArrayList<>(held); held.clear(); }
            go.forEach(Runnable::run);
        }
    }

    @Test void sendWaitWaitsForQueueSpaceWhereSendDrops() throws Exception {
        var clock = new ManualClock();
        Duration lifetime = Duration.ofMillis(1);
        var waitOptions = DatagramSendOptions.builder().deadline(new DatagramSendOptions.Deadline.After(lifetime)).build();
        var noDeadline = DatagramSendOptions.builder().deadline(DatagramSendOptions.Deadline.None.INSTANCE).build();
        try (var loops = EventLoops.create(1)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .enableDatagrams(true).datagram(DatagramConfig.builder().sendQueue(2).noQueueDelay().defaults(waitOptions).build()).build();
            var gate = new Gate();
            PipeIo[] p = MemoryPipe.pair(Framing.BYTE_STREAM);
            var server = CompletableFuture.supplyAsync(() -> {
                try { return Zmux.start(p[1], Role.SERVER, cfg); }
                catch (Exception e) { throw new CompletionException(e); }
            }, r -> Thread.ofVirtual().start(r));
            try (var c = Zmux.start(gate.wrap(p[0]), Role.CLIENT, cfg); var s = server.get(20, TimeUnit.SECONDS)) {
                c.datagrams().trySendDatagram(ByteBuffer.allocate(1), noDeadline);
                assertEquals(1, s.datagrams().receiveDatagram(Duration.ofSeconds(20)).length);
                gate.holdCompletions();
                try {
                    c.datagrams().trySendDatagram(ByteBuffer.allocate(1), noDeadline);
                    gate.writeHeld.get(20, TimeUnit.SECONDS);
                    for (int i = 0; i < 8; i++) c.datagrams().trySendDatagram(ByteBuffer.allocate(1), noDeadline);
                    assertThrows(SocketTimeoutException.class,
                            () -> c.datagrams().sendDatagramWait(ByteBuffer.allocate(1), DatagramSendOptions.INHERIT, Duration.ZERO));

                    var timedOut = waitForDatagram(c, ByteBuffer.wrap(new byte[] {7}));
                    clock.whenDueBy(lifetime.toNanos()).get(20, TimeUnit.SECONDS);
                    assertFalse(timedOut.isDone());
                    clock.advance(lifetime);
                    var error = assertThrows(ExecutionException.class, () -> timedOut.get(20, TimeUnit.SECONDS));
                    assertEquals(DatagramDroppedException.Reason.DEADLINE,
                            assertInstanceOf(DatagramDroppedException.class, error.getCause()).reason());

                    var queued = waitForDatagram(c, ByteBuffer.wrap(new byte[] {9}));
                    clock.whenDueBy(2 * lifetime.toNanos()).get(20, TimeUnit.SECONDS);
                    assertFalse(queued.isDone());
                    gate.open();
                    queued.get(20, TimeUnit.SECONDS);
                    for (int i = 0; i < 3; i++) assertArrayEquals(new byte[] {0}, s.datagrams().receiveDatagram(Duration.ofSeconds(20)));
                    assertArrayEquals(new byte[] {9}, s.datagrams().receiveDatagram(Duration.ofSeconds(20)));
                } finally {
                    gate.open();
                }
            }
        }
    }

    private static CompletableFuture<Void> waitForDatagram(ZmuxSession session, ByteBuffer payload) {
        return CompletableFuture.runAsync(() -> {
            try { session.datagrams().sendDatagramWait(payload, DatagramSendOptions.INHERIT); }
            catch (Exception e) { throw new CompletionException(e); }
        }, r -> Thread.ofVirtual().start(r));
    }
}
