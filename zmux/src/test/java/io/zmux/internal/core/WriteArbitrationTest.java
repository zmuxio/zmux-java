package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.memory.SharedMemory;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
final class WriteArbitrationTest {
    @Test void wakeCanTurnPressureOnAndOffWithoutNestingCallbacks() {
        pressureDuringDelivery(false);
    }

    @Test void anotherThreadCanTurnPressureOnAndOffDuringDelivery() {
        pressureDuringDelivery(true);
    }

    private static void pressureDuringDelivery(boolean concurrent) {
        var depth = new AtomicInteger();
        var peak = new AtomicInteger();
        var changes = new AtomicInteger();
        var owner = new java.util.concurrent.atomic.AtomicReference<MemoryBudget>();
        var receiver = new java.util.concurrent.atomic.AtomicReference<SharedMemory.Receive>();
        var budget = new MemoryBudget(100, () -> {
            peak.accumulateAndGet(depth.incrementAndGet(), Math::max);
            try {
                changes.incrementAndGet();
                if (owner.get().pressure()) {
                    assertEquals(10, receiver.get().renew(10, 11, 1, 1));
                    owner.get().release(90);
                }
            } finally {
                depth.decrementAndGet();
            }
        });
        owner.set(budget);
        var account = budget.reserveReceive(new SharedMemory.Admission(10, 10, 1, 0, 0, 0, 0, 1, 1, 1));
        try {
            receiver.set(account);
            var window = new AtomicInteger();
            account.onRoom(window::incrementAndGet);
            Runnable flip = () -> assertTrue(budget.tryCharge(90));
            account.register(new Object(), 1, 1, 0, true, () -> {
                if (concurrent) CompletableFuture.runAsync(flip, Thread::startVirtualThread).join();
                else flip.run();
                assertEquals(2, changes.get());
            });
            assertEquals(2, budget.snapshot().sequence());
            assertEquals(2, changes.get());
            assertEquals(1, peak.get());
            assertEquals(1, window.get());
            assertFalse(budget.pressure());
            assertEquals(10, budget.used());
        } finally {
            account.close();
        }
    }

    @Test void throwingWakeCannotStrandItsBatchOrReentrantOffers() {
        var budget = new MemoryBudget(100, null);
        var account = budget.reserveReceive(new SharedMemory.Admission(10, 10, 1, 0, 0, 0, 0, 1, 1, 1));
        var failure = new IllegalStateException("wake failed");
        var seen = new java.util.ArrayList<Integer>();
        try {
            assertTrue(budget.tryCharge(90));
            account.register(new Object(), 1, 1, 0, false, () -> {
                seen.add(1);
                account.register(new Object(), 1, 1, 0, false, () -> seen.add(3));
                throw failure;
            });
            account.register(new Object(), 1, 1, 0, false, () -> seen.add(2));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> budget.release(90)));
            assertEquals(java.util.List.of(1, 2, 3), seen);
            assertEquals(3, budget.snapshot().offeredBytes());
        } finally {
            account.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void oneBypassAndCancellationDuringDelivery() {
        var budget = new MemoryBudget(Long.MAX_VALUE, null);
        var session = new Session(CoreConfig.builder().budget(budget).build(), 0);
        var account = session.conn.receiveAccount();
        long base = budget.used();
        budget.limit(base + 4);
        assertTrue(budget.tryCharge(4));
        var head = new Object();
        var young = new Object();
        var successor = new Object();
        var delivering = new CompletableFuture<Void>();
        var proceed = new CompletableFuture<Void>();
        var done = new CompletableFuture<Void>();
        var wakes = new AtomicInteger();
        try {
            account.register(head, 4, 4, 0, false, wakes::incrementAndGet);
            account.register(young, 1, 1, 0, false, () -> {
                delivering.complete(null);
                proceed.join();
                account.withdraw(young);
            });
            Thread.startVirtualThread(() -> {
                try {
                    budget.release(3);
                    done.complete(null);
                } catch (Throwable error) {
                    done.completeExceptionally(error);
                }
            });
            delivering.join();
            assertEquals(2, budget.snapshot().protectedBytes());
            assertFalse(budget.tryCharge(1));
            account.withdraw(young);
            assertEquals(3, budget.snapshot().protectedBytes());
            account.register(successor, 1, 1, 0, false, wakes::incrementAndGet);
            assertEquals(0, account.offered(successor));
            account.withdraw(head);
            assertEquals(1, account.offered(successor));
            assertEquals(0, wakes.get());
            proceed.complete(null);
            done.join();
            assertEquals(1, wakes.get());
            assertTrue(account.claim(successor, 1, SharedMemory.Receive.Use.VIEW));
            assertFalse(account.claim(successor, 1, SharedMemory.Receive.Use.VIEW));
            account.releaseView(1);
            budget.release(1);
            assertEquals(base, budget.used());
        } finally {
            proceed.complete(null);
            session.abandon();
        }
        assertEquals(0, budget.used());
    }

    @Test void sharedLogicalRoomAllowsOneBypassAndLeavesIndependentFloorsFree() {
        int floor = (int) MemoryBudget.SendLedger.SMALL;
        long limit = 4L * floor;
        var session = new Session(CoreConfig.builder().sendBuffer(limit).build(), 0);
        var ledger = session.conn;
        var head = new Stream(true, true).snd;
        var next = new Stream(true, true).snd;
        var independent = new Stream(true, true).snd;
        try {
            ledger.refresh(head, 2L * floor, false, 0, false);
            ledger.refresh(next, floor, false, 0, false);
            ledger.waitForRoom(head, floor + 1, floor + 1);
            assertEquals(floor, ledger.quote(next, limit, null, 0));
            var storage = new SendBacking(null, null, 0);
            assertEquals(1, ledger.reserve(next, limit, storage, 1, 1, 1, null));
            ledger.settle(next, 0, 1, -1);
            assertEquals(0, ledger.quote(next, limit, null, 0));
            assertEquals(floor, ledger.quote(independent, limit, null, 0));
            ledger.refresh(next, floor - 1, false, 0, false);
            assertSame(head, ledger.readyDirection(limit, null));
            ledger.waitForRoom(head, 0, 1);
            assertEquals(floor + 1, ledger.quote(next, limit, null, 0));
        } finally {
            session.abandon();
        }
    }

    @Test void repricingPreservesAgeAndTheBypassAlreadyUsed() {
        var budget = new MemoryBudget(Long.MAX_VALUE, null);
        var session = new Session(CoreConfig.builder().budget(budget).build(), 0);
        var account = session.conn.receiveAccount();
        var head = new Object();
        var second = new Object();
        var last = new Object();
        try {
            budget.limit(budget.used() + 8);
            assertTrue(budget.tryCharge(8));
            account.register(head, 7, 7, 0, false, () -> fail("obsolete price"));
            account.register(second, 2, 2, 0, false, () -> {});
            account.register(last, 1, 1, 0, false, () -> {});
            budget.release(3);
            assertEquals(2, account.offered(second));
            account.register(head, 5, 5, 0, false, () -> {});
            assertEquals(1, budget.snapshot().protectedBytes());
            assertEquals(0, account.offered(last));
            budget.release(4);
            assertEquals(5, account.offered(head));
            budget.release(1);
            assertEquals(1, account.offered(last));
        } finally {
            session.abandon();
        }
        assertEquals(0, budget.used());
    }

    @Test void transferNotifiesOnlyAfterBothLedgersAreReadable() {
        var a = new MemoryBudget(16L << 20, null);
        var b = new MemoryBudget(16L << 20, null);
        var from = ConnFlow.reserveInitial(a, 16384, 0, 0, false, 65535);
        var to = ConnFlow.reserveInitial(b, 16384, 0, 0, false, 65535);
        var conn = new ConnFlow(16384, () -> {}, to, false, () -> {});
        var writer = new SendBacking(conn, to, 0);
        var direction = new Stream(true, true).snd;
        var root = new io.zmux.internal.buffer.ReadBuf(java.nio.ByteBuffer.allocate(32), null);
        assertTrue(from.reserve(32));
        root.prepaid(from, false);
        var observed = new CompletableFuture<Long>();
        var loans = new io.zmux.internal.buffer.ReceiveLoans(32, 2, from, () -> {
            Thread.startVirtualThread(() -> observed.complete(a.snapshot().loaned() + b.snapshot().foreign()));
            assertEquals(32L, observed.orTimeout(10, java.util.concurrent.TimeUnit.SECONDS).join());
        });
        assertSame(root, loans.transfer(root, true, ignored -> !Thread.holdsLock(loans)));
        assertEquals(1, conn.reserve(direction, 65536, writer, 1, 1, 0, root));
        assertTrue(observed.isDone());
        conn.settle(direction, 0, 1, -1);
        writer.releaseSlice();
        root.unref();
        from.close();
        to.close();
        assertEquals(0, a.used() + b.used());
    }

    @Test void closingAnAccountPreservesOtherOffers() {
        var budget = new MemoryBudget(Long.MAX_VALUE, null);
        var config = CoreConfig.builder().budget(budget).build();
        var first = new Session(config, 0);
        var second = new Session(config, 0);
        Object key = new Object();
        try {
            first.conn.receiveAccount().register(key, 3, 3, 0, false, () -> {});
            second.conn.receiveAccount().register(key, 5, 5, 0, false, () -> {});
            assertEquals(8, budget.snapshot().offeredBytes());
            first.abandon();
            assertEquals(5, budget.snapshot().offeredBytes());
            assertEquals(5, second.conn.receiveAccount().offered(key));
        } finally {
            second.abandon();
        }
        assertEquals(0, budget.used());
    }
}
