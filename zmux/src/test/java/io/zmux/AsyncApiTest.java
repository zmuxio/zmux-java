package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.internal.core.DatagramTestAccess;
import io.zmux.internal.loop.Operation;
import java.io.ByteArrayOutputStream;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class AsyncApiTest {
    private static <T> T get(Future<T> value) throws Exception { return value.get(5, TimeUnit.SECONDS); }
    private static void latch(CountDownLatch value) {
        try { if (!value.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("test latch timed out"); }
        catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new IllegalStateException(error); }
    }
    private static byte[] read(ZmuxReceiveStream stream) throws Exception {
        var bytes = new ByteArrayOutputStream();
        for (Chunk chunk; (chunk = get(stream.readChunkAsync(65536))) != null;) {
            try (Chunk owned = chunk) { bytes.writeBytes(owned.copy()); }
        }
        return bytes.toByteArray();
    }
    @Test void fifoAsyncWritesAndSynchronousFinUseOneDirectionOwner() throws Exception {
        try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor();
             var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = get(pair.client().openBiAsync(Preamble.EMPTY));
            var incoming = pair.server().acceptBiAsync();
            byte[] first = new byte[1 << 20], second = new byte[1 << 20];
            Arrays.fill(first, (byte) 17); Arrays.fill(second, (byte) 29);
            var one = ByteBuffer.wrap(first); var two = ByteBuffer.wrap(second);
            var a = sender.writeAsync(one); var b = sender.writeAsync(two);
            var fin = workers.submit(() -> { sender.finish(); return null; });
            var receiver = get(incoming); byte[] actual = read(receiver);
            get(a); get(b); get(fin);
            assertEquals(first.length + second.length, actual.length);
            assertArrayEquals(first, Arrays.copyOfRange(actual, 0, first.length));
            assertArrayEquals(second, Arrays.copyOfRange(actual, first.length, actual.length));
            assertEquals(one.limit(), one.position()); assertEquals(two.limit(), two.position());
            assertEquals(sender.pinId(), get(sender.pinIdAsync()));
            assertFalse(a.cancel(true)); sender.close(); receiver.close();
        }
    }
    @Test void unidirectionalOpenAcceptAndAsyncFinShareCreditAndEof() throws Exception {
        try (var loops = EventLoops.create(2); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var incoming = pair.server().acceptUniAsync();
            var sender = get(pair.client().openUniAsync(Preamble.EMPTY));
            var written = sender.writeAsync(ByteBuffer.wrap(new byte[] {3, 4, 5}));
            var fin = sender.finishAsync();
            var receiver = get(incoming);
            assertArrayEquals(new byte[] {3, 4, 5}, read(receiver)); get(written); get(fin);
            sender.close(); receiver.close();
        }
    }
    @Test void cancelledAcceptAndCreditWaitDoNotConsumeAnotherStreamsSlot() throws Exception {
        try (var loops = EventLoops.create(2); var pair = Pair.memory(ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build()).maxIncomingStreams(4).build())) {
            var accept = pair.server().acceptBiAsync(); assertTrue(accept.cancel(true));
            var held = new ArrayList<ZmuxStream>();
            for (int i = 0; i < 4; i++) held.add(get(pair.client().openBiAsync(Preamble.EMPTY)));
            var first = held.getFirst();
            var waiting = pair.client().openBiAsync(Preamble.EMPTY); assertTrue(waiting.cancel(true));
            assertTrue(waiting.isCancelled()); first.close();
            var next = get(pair.client().openBiAsync(Preamble.EMPTY));
            get(next.writeAsync(ByteBuffer.wrap(new byte[] {8})));
            var receiver = get(pair.server().acceptBiAsync());
            ByteBuffer bytes = ByteBuffer.allocate(1); assertEquals(1, get(receiver.readAsync(bytes)));
            assertEquals(8, bytes.get(0)); next.close(); receiver.close();
            for (var stream : held) stream.close();
        }
    }
    @Test void concurrentCancellationAcknowledgementsDoNotLoseWakeupsOrConsumeData() throws Exception {
        try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor();
             var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY); sender.pinId();
            var receiver = pair.server().acceptBi(); ByteBuffer abandoned = ByteBuffer.allocate(8);
            var pending = receiver.readAsync(abandoned);
            receiver.session.run(op -> true);
            var entered = new CountDownLatch(1); var proceed = new CountDownLatch(1);
            receiver.session.driver.executeCarrier(() -> { entered.countDown(); latch(proceed); });
            latch(entered);
            var callers = new ArrayList<Future<Boolean>>(); var started = new CountDownLatch(8);
            try {
                for (int i = 0; i < 8; i++) callers.add(workers.submit(() -> { started.countDown(); return pending.cancel(true); }));
                latch(started);
            } finally { proceed.countDown(); }
            boolean accepted = false;
            for (var caller : callers) accepted |= get(caller);
            assertTrue(accepted, "at least one cancelling caller must win");
            assertTrue(pending.isDone()); assertTrue(pending.isCancelled()); assertEquals(0, abandoned.position());
            get(sender.writeAsync(ByteBuffer.wrap(new byte[] {7})));
            var received = ByteBuffer.allocate(1); assertEquals(1, get(receiver.readAsync(received)));
            assertEquals(7, received.get(0)); assertEquals(0, abandoned.position()); sender.close(); receiver.close();
        }
    }
    @Test void decidedOutcomeRefusesCancellationButACallerCompletionStillWins() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var entered = new CountDownLatch(1); var proceed = new CountDownLatch(1);
            var result = pair.client().async(op -> 42, null, null, Long.MAX_VALUE, raw -> {
                assertFalse(io.zmux.internal.loop.SessionHost.onHostThread()); entered.countDown(); latch(proceed); return (Integer) raw;
            });
            try {
                latch(entered); assertFalse(result.cancel(true)); assertFalse(result.isCancelled());
                assertTrue(result.complete(99)); // CompletableFuture contract: the caller's completion wins.
            } finally { proceed.countDown(); }
            assertEquals(99, get(result));
        }
    }
    @Test void aReadQueuedBehindAnotherTimesOutWithoutTouchingItsBuffer() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY); sender.pinId();
            var receiver = pair.server().acceptBi();
            var first = receiver.readAsync(ByteBuffer.allocate(1));
            receiver.setReadTimeout(Duration.ofMillis(100));
            var destination = ByteBuffer.allocate(1); var next = receiver.readAsync(destination);
            var error = assertThrows(ExecutionException.class, () -> get(next));
            assertInstanceOf(SocketTimeoutException.class, error.getCause()); assertEquals(0, destination.position());
            assertTrue(first.cancel(true));
            receiver.clearReadTimeout(); sender.write(new byte[] {3});
            var got = ByteBuffer.allocate(1); assertEquals(1, get(receiver.readAsync(got))); assertEquals(3, got.get(0));
        }
    }
    @Test void ownedChunkCancelledBehindAWriteIsReleasedOnceWithoutBeingRead() throws Exception {
        try (var loops = EventLoops.create(2); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY); sender.setSendBuffer(16384);
            var first = sender.writeAsync(ByteBuffer.allocate(4 << 20));
            var receiver = pair.server().acceptBi();
            var released = new AtomicInteger();
            var releaseObserved = new CountDownLatch(1);
            var chunk = Chunk.of(ByteBuffer.wrap(new byte[] {5, 6}), () -> {
                released.incrementAndGet();
                releaseObserved.countDown();
            });
            var second = sender.writeChunkAsync(chunk);
            assertThrows(IllegalStateException.class, chunk::remaining);
            assertTrue(second.cancel(true)); // Never waits: the loop releases the chunk afterwards.
            latch(releaseObserved);
            assertTrue(first.cancel(true)); sender.close(); receiver.close(); assertEquals(1, released.get());
        }
    }
    @Test void aFailingWithdrawalCannotStrandTheRemainingPendingOperations() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var withdrawn = new AtomicInteger();
            var first = pair.client().async(op -> Operation.PENDING,
                    op -> { withdrawn.incrementAndGet(); throw new IllegalStateException("withdraw"); }, null, Long.MAX_VALUE, raw -> raw);
            var second = pair.client().acceptBiAsync();
            pair.client().run(op -> true); pair.client().close();
            assertThrows(ExecutionException.class, () -> get(first));
            assertThrows(ExecutionException.class, () -> get(second));
            get(pair.client().closed().toCompletableFuture()); assertEquals(1, withdrawn.get());
        }
    }

    @Test void completionsNeverRunOnALoopAndADecidedOutcomeCannotBeCancelled() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var pending = pair.client().acceptBiAsync();
            var callback = pending.handle((value, error) -> { assertFalse(io.zmux.internal.loop.SessionHost.onHostThread()); return true; });
            var opened = pair.server().openBi(Preamble.EMPTY); opened.write(new byte[] {1});
            assertTrue(get(callback)); assertFalse(pending.cancel(true)); assertFalse(pending.isCancelled());
        }
    }

    @Test void closingLoopWaitsForSynchronousAttemptBeforeReturningItsBuffer() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var admissionStopped = new CountDownLatch(1);
            var proceed = new CountDownLatch(1);
            CompletableFuture<Object> outcome = new CompletableFuture<>();
            ByteBuffer buffer = ByteBuffer.allocate(1);
            Thread caller = Thread.ofVirtual().start(() -> {
                try {
                    outcome.complete(pair.client().call(op -> {
                        stopAdmissionOnOwner(loops, admissionStopped);
                        latch(proceed);
                        buffer.put((byte) 9);
                        return 1;
                    }, null, Long.MAX_VALUE));
                } catch (java.io.IOException error) { outcome.completeExceptionally(error); }
            });
            try {
                latch(admissionStopped);
                assertFalse(pair.client().driver.executeCarrier(() -> fail("closing loop accepted carrier work")));
                caller.interrupt();
                assertFalse(outcome.isDone(), "caller returned while the owner still held its buffer");
            } finally { proceed.countDown(); }
            assertEquals(1, get(outcome));
            assertEquals(1, buffer.position());
            caller.join(Duration.ofSeconds(20));
            assertFalse(caller.isAlive());
        }
    }

    private static void stopAdmissionOnOwner(EventLoops loops, CountDownLatch stopped) {
        // With a single loop, close invoked by its owner closes admission and
        // returns without joining itself. The current attempt still owns its buffer.
        loops.close();
        stopped.countDown();
    }

    @Test void publicReadTimeoutLeavesNoLateAccessToTheBorrowedBuffer() throws Exception {
        try (var loops = EventLoops.create(2); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY); sender.pinId();
            var receiver = pair.server().acceptBi(); receiver.setReadTimeout(Duration.ofMillis(10));
            var destination = ByteBuffer.allocate(8); var timed = receiver.readAsync(destination);
            var failure = assertThrows(ExecutionException.class, () -> get(timed));
            assertInstanceOf(SocketTimeoutException.class, failure.getCause());
            assertFalse(timed.isCancelled()); assertEquals(0, destination.position());
            receiver.clearReadTimeout(); sender.write(new byte[] {11});
            var next = ByteBuffer.allocate(1); assertEquals(1, get(receiver.readAsync(next)));
            assertEquals(11, next.get(0)); assertEquals(0, destination.position()); sender.close(); receiver.close();
        }
    }

    @Test void readOnlyDestinationValidationIsSharedWithoutFailingTheSession() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY); sender.pinId(); var receiver = pair.server().acceptBi();
            var invalid = ByteBuffer.allocate(1).asReadOnlyBuffer();
            assertThrows(java.nio.ReadOnlyBufferException.class, () -> receiver.readAsync(invalid));
            assertThrows(java.nio.ReadOnlyBufferException.class, () -> receiver.read(invalid));
            assertEquals(0, receiver.read(ByteBuffer.allocate(0).asReadOnlyBuffer()));
            assertEquals(0, get(receiver.readAsync(ByteBuffer.allocate(0).asReadOnlyBuffer())));
            sender.write(new byte[] {4}); var valid = ByteBuffer.allocate(1);
            assertEquals(1, get(receiver.readAsync(valid))); assertEquals(4, valid.get(0)); sender.close(); receiver.close();
        }
    }

    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void submissionAfterLoopClosureReturnsOwnedChunksWithoutRegisteringWaiters() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY); var released = new AtomicInteger();
            loops.close();
            var chunk = Chunk.of(ByteBuffer.wrap(new byte[] {2}), released::incrementAndGet);
            var write = sender.writeChunkAsync(chunk);
            assertThrows(ExecutionException.class, () -> get(write)); assertEquals(1, released.get());
            assertThrows(IllegalStateException.class, chunk::remaining);
            assertThrows(ExecutionException.class, () -> get(pair.client().acceptBiAsync()));
            Leaks.none(loops); sender.close();
        }
    }
    @Test void writeOwnerNeverBlocksTryWriteAndHoldsFinishBehindAPendingWrite() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY);
            sender.setSendBuffer(16384);
            var pending = sender.writeAsync(ByteBuffer.allocate(4 << 20));
            assertEquals(0, sender.tryWrite(ByteBuffer.allocate(1)));
            var finish = sender.finishAsync();
            pair.client().run(op -> true);
            assertFalse(pending.isDone());
            assertFalse(finish.isDone());
            assertTrue(finish.cancel(true));
            sender.close();
            assertThrows(ExecutionException.class, () -> get(pending));
        }
    }
    @Test void completionsOfOneStreamArriveInOrderAndCancellationNeverWaitsForTheLoop() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            var sender = pair.client().openBi(Preamble.EMPTY);
            var order = new java.util.concurrent.ConcurrentLinkedQueue<Integer>();
            var writes = new ArrayList<CompletableFuture<Void>>();
            for (int i = 0; i < 200; i++) { int n = i; writes.add(sender.writeAsync(ByteBuffer.allocate(64)).thenRun(() -> order.add(n))); }
            for (var write : writes) get(write);
            assertEquals(java.util.stream.IntStream.range(0, 200).boxed().toList(), new ArrayList<>(order));
            var receiver = pair.server().acceptBi();
            var pending = pair.server().acceptBiAsync(); pair.server().run(op -> true);
            var entered = new CountDownLatch(1); var proceed = new CountDownLatch(1);
            pair.server().driver.executeCarrier(() -> { entered.countDown(); latch(proceed); });
            try { latch(entered); assertTrue(pending.cancel(true)); assertTrue(pending.isCancelled()); }
            finally { proceed.countDown(); }
            sender.close(); receiver.close();
        }
    }
    /**
     * A chunk read decided just before the application completes its future from outside (as
     * orTimeout does) reaches nobody: the publication, queued on the completion context behind a
     * blocked dependent, must release it rather than drop it.
     */
    @Test void aValueDecidedBeforeAnOutsideCompletionIsReleased() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.defaults())) {
            var driver = pair.client().driver;
            var blocked = new CountDownLatch(1); var gate = new CountDownLatch(1);
            // A dependent registered before its operation completes runs on the completion context: it holds it.
            var holdOp = new Operation<Object>(driver, self -> true, null);
            var hold = ZmuxSession.future(holdOp, r -> r).thenRun(() -> { blocked.countDown(); latch(gate); });
            holdOp.submit();
            latch(blocked);
            var released = new AtomicInteger();
            var buf = new io.zmux.internal.buffer.ReadBuf(ByteBuffer.allocate(16), ignored -> released.incrementAndGet());
            var readOp = new Operation<Object>(driver, self -> new io.zmux.internal.core.StreamRecv.Chunk(buf.data(), buf, false), null);
            ZmuxFuture<Chunk> read = ZmuxSession.future(readOp, r -> new Chunk((io.zmux.internal.core.StreamRecv.Chunk) r));
            try {
                readOp.submit();
                // Its submission and this barrier run in order on the session mailbox.
                pair.client().run(op -> true);
                assertTrue(readOp.isDone());
                // Decided, its publication queued behind the held context: the outside completion wins.
                assertTrue(read.completeExceptionally(new TimeoutException()));
            } finally {
                gate.countDown();
            }
            get(hold);
            // Published after the read's publication on the same context.
            var afterOp = new Operation<Object>(driver, self -> true, null);
            var after = ZmuxSession.future(afterOp, r -> r);
            afterOp.submit();
            get(after);
            assertEquals(1, released.get(), "the undelivered chunk was not released");
        }
    }
    /** A cancelled datagram receive takes nothing and passes on the wake-up it was given; a taken datagram cannot be cancelled. */
    @Test void asyncDatagramReceivesKeepOrderAndPassOnAWakeup() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true).build())) {
            var sender = pair.client().openBi(); sender.flush();
            var stream = pair.server().acceptBi();
            var session = pair.server();
            var first = stream.receiveDatagramAsync(); var second = stream.receiveDatagramAsync();
            var one = session.datagrams().receiveDatagramAsync(); var two = session.datagrams().receiveDatagramAsync();
            session.run(op -> { // Both datagrams wake a receive that is cancelled before the loop gets to it.
                assertTrue(first.cancel(true)); assertTrue(one.cancel(true));
                DatagramTestAccess.arrive(session.core, stream.st, new byte[] {1});
                DatagramTestAccess.arrive(session.core, null, new byte[] {2});
                return null;
            });
            assertArrayEquals(new byte[] {1}, get(second).payload()); assertArrayEquals(new byte[] {2}, get(two));
            assertTrue(first.isCancelled()); assertFalse(second.cancel(true));
            var queued = stream.receiveDatagramAsync();
            sender.trySendDatagram(5, ByteBuffer.wrap(new byte[] {3}));
            assertEquals(5, get(queued).context());
            var ended = stream.receiveDatagramAsync(); var sessionEnded = session.datagrams().receiveDatagramAsync();
            session.abort(1, "gone");
            for (var receive : java.util.List.of(ended, sessionEnded)) {
                assertInstanceOf(SessionClosedException.class, assertThrows(ExecutionException.class, () -> get(receive)).getCause());
            }
        }
    }
}
