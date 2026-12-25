package io.zmux.internal.loop;

import io.zmux.internal.memory.MemoryBudget;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.CoreProbe;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.Session;

import io.zmux.internal.core.Time;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
final class SendBackingWaitTest {
    private static final class Host extends SessionHost {
        private final ConcurrentLinkedQueue<Runnable> commands = new ConcurrentLinkedQueue<>();

        Host() { super(0); }
        @Override public boolean inLoop() { return true; }
        @Override public boolean tryExecute(Runnable task) { commands.add(task); return true; }
        @Override protected void requestRoundEnd() {}
        @Override protected void wakeAt(long deadline) {}
        @Override protected long timerNow() { return 0; }

        void deliver() {
            for (Runnable task; (task = commands.poll()) != null;) task.run();
        }
    }

    @Test void timeoutBeforeOwnerDeliveryHandsTheOpenToTheNextOperation() throws Exception {
        var budget = new MemoryBudget(16L << 20, null);
        var config = CoreConfig.builder().budget(budget);
        config.local().maxStreamsBidi = config.local().maxStreamsUni = 0;
        var host = new ControlledSession(config.build());
        var pending = new java.util.ArrayDeque<Runnable>();
        host.core.onMemoryCommand(pending::addLast);
        var streams = host.core.streams();
        // Price an open using a separate account to keep this owner's
        // initial stream-count state untouched.
        var probe = new Session(config.build(), 0);
        long before = budget.used();
        probe.streams().openStream(true);
        long unit = budget.used() - before;
        probe.abandon();
        long base = budget.used();
        budget.limit(base + unit);
        assertTrue(budget.tryCharge(unit));
        Operation.Step step = op -> {
            try { return streams.openStream(true, op); }
            catch (CoreException denied) {
                assertEquals(CoreException.Reason.MEMORY_BUDGET, denied.reason());
                host.core.waitOpenMemory(true, op);
                return Operation.PENDING;
            }
        };
        Operation.Withdraw withdraw = op -> streams.cancelOpenWait(true, op);
        var first = new Operation<>(host.owner, step, withdraw);
        var second = new Operation<>(host.owner, step, withdraw);
        try {
            first.run();
            second.run();
            budget.release(unit);
            assertEquals(1, pending.size());
            assertTrue(first.settle(new SocketTimeoutException("scripted expiry")));
            assertEquals(2, pending.size());
            assertFalse(budget.tryCharge(1));
            pending.removeLast().run();
            assertTrue(second.isDone());
            assertInstanceOf(io.zmux.internal.core.Stream.class, second.outcome());
            pending.removeFirst().run();
            assertInstanceOf(SocketTimeoutException.class, first.outcome());
            assertEquals(budget.limit(), budget.used());
        } finally { host.core.abandon(); }
        assertEquals(0, budget.used());
    }

    @Test void publishedBufferLimitAppliesBeforeTheNextLoopTurn() throws Exception {
        var host = new ControlledSession(CoreConfig.defaults());
        try {
            var stream = host.core.streams().openStream(false);
            var lane = host.owner.lanes.of(stream).send();
            host.core.streams().holdSendBuffer(stream, 16384);
            assertEquals(16384, lane.tryWrite(ByteBuffer.allocate(65536)));
            assertEquals(0, lane.tryWrite(ByteBuffer.allocate(1)));
            host.core.streams().holdSendBuffer(stream, 32768);
            assertEquals(16384, lane.tryWrite(ByteBuffer.allocate(65536)));
            lane.drain();
            assertEquals(32768, host.core.statsSnapshot().gauges().sendBuffered());
        } finally { host.core.abandon(); }
    }

    @Test void aDrainedTailReleasesBothProducerAndRingReferences() throws Exception {
        var memory = new MemoryBudget(CoreConfig.UNLIMITED, null);
        var host = new ControlledSession(CoreConfig.builder().budget(memory).build());
        long idle = memory.snapshot().liveUniqueBacking();
        var stream = host.core.streams().openStream(false);
        var lane = host.owner.lanes.of(stream).send();
        var before = host.core.statsSnapshot().gauges().memory();
        assertEquals(1, lane.tryWrite(ByteBuffer.wrap(new byte[] {1})));
        var published = host.core.statsSnapshot().gauges().memory();
        assertEquals(1, published.sendBuffered());
        assertEquals(0, published.reservedUncommitted());
        lane.drain();
        var cut = host.core.statsSnapshot().gauges().memory();
        assertEquals(1, cut.sendBuffered());
        assertEquals(0, cut.reservedUncommitted());
        assertEquals(0, cut.workspaceInUse(), "the budget had room");
        assertEquals(16896, cut.liveUniqueBacking() - before.liveUniqueBacking());
        host.core.sending().reset(stream, 0);
        assertEquals(idle, memory.snapshot().liveUniqueBacking());
        host.core.abandon();
        assertEquals(0, memory.snapshot().committed());
    }

    @Test void writableObserversLeaveTheTurnFreeUntilTheSendSpaceReturns() throws Exception {
        var budget = new MemoryBudget(CoreConfig.UNLIMITED, null);
        var core = new Session(CoreConfig.builder().role(CoreConfig.Role.RESPONDER).budget(budget).build(), 0);
        var host = new Host();
        var driver = new SessionRuntime(host, core, DriverHooks.NONE);
        var st = CoreProbe.peerStream(core, 1 << 20);
        var lane = driver.lanes.of(st).send();
        var backing = core.sending().backing(st);
        budget.limit(budget.used());
        var held = new ArrayList<ReadBuf>();
        for (ReadBuf block; (block = backing.block()) != null;) held.add(block);
        assertEquals(4, held.size());
        try (var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var first = workers.submit(() -> lane.awaitWritable(Long.MAX_VALUE));
            var second = workers.submit(() -> lane.awaitWritable(Long.MAX_VALUE));
            try {
                while (budget.snapshot().waitingObservers() != 2) {
                    if (first.isDone() || second.isDone()) fail("premature readiness");
                    if (Thread.interrupted()) throw new InterruptedException();
                    Thread.onSpinWait();
                }
                assertTrue(lane.tryEnter());
                lane.releaseTurn();
                assertEquals(0, budget.snapshot().waitingConsumers());
                held.removeLast().unref();
                assertEquals(16384L, first.get(10, TimeUnit.SECONDS));
                assertEquals(16384L, second.get(10, TimeUnit.SECONDS));
                assertEquals(0, budget.snapshot().offeredBytes());
                assertEquals(0, budget.snapshot().waitingObservers());
            } finally {
                first.cancel(true);
                second.cancel(true);
            }
        } finally {
            driver.failInternalNow(new IllegalStateException("test cleanup"));
            host.deliver();
            held.forEach(ReadBuf::unref);
        }
        assertEquals(0, budget.used());
    }

    @Test void aWriteWaitingForBackingCanBeCancelledTimedOutAndClosed() throws Exception {
        var budget = new MemoryBudget(CoreConfig.UNLIMITED, null);
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).budget(budget);
        var core = new Session(config.build(), 0);
        var host = new Host();
        var driver = new SessionRuntime(host, core, DriverHooks.NONE);
        var stream = CoreProbe.peerStream(core, 1 << 20);
        var lane = driver.lanes.of(stream).send();
        budget.limit(budget.used());
        var held = new ArrayList<ReadBuf>();
        var backing = core.sending().backing(stream);
        for (ReadBuf block; (block = backing.block()) != null;) held.add(block);
        assertEquals(4, held.size());
        try {
            var cancelled = lane.writeAsync(ByteBuffer.allocate(1), null, null, Time.NEVER);
            host.deliver();
            assertFalse(cancelled.isDone());
            assertTrue(cancelled.cancel());
            assertTrue(cancelled.isCancelled());

            var expires = lane.writeAsync(ByteBuffer.allocate(1), null, null, System.nanoTime() + 600 * Time.SECOND);
            host.deliver();
            assertFalse(expires.isDone());
            host.runTimers(host.earliestTimer());
            host.deliver();
            assertInstanceOf(SocketTimeoutException.class, expires.outcome());

            var closing = lane.writeAsync(ByteBuffer.allocate(1), null, null, Time.NEVER);
            host.deliver();
            assertFalse(closing.isDone());
            var done = new CompletableFuture<>();
            assertTrue(closing.onDoneIndependent(() -> done.complete(closing.outcome())));
            driver.failInternalNow(new IllegalStateException("test close"));
            assertInstanceOf(CoreException.class, done.get(25, TimeUnit.SECONDS));
        } finally {
            driver.failInternalNow(new IllegalStateException("test cleanup"));
            host.deliver();
            held.forEach(ReadBuf::unref);
        }
        assertEquals(0, budget.used());
    }
}
