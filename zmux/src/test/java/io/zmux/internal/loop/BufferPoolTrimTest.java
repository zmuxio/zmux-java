package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveSizes;
import io.zmux.internal.buffer.WriteWorkspace;
import io.zmux.internal.core.Batch;
import io.zmux.internal.core.BatchFixture;
import io.zmux.internal.core.Session;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.memory.SharedMemory;
import org.junit.jupiter.api.Test;

class BufferPoolTrimTest {
    private static final int SIZE = 4096;

    private static void cycle(BufferPool pool, int n) {
        var held = new ReadBuf[n];
        for (int i = 0; i < n; i++) held[i] = pool.takeRecord(SIZE);
        for (ReadBuf buf : held) buf.unref();
    }

    @Test void encoderReusesFundedClassesOnlyAfterBothViewsReturn() {
        var pool = new BufferPool(BufferPool.DEFAULT_IDLE_BYTES);
        pool.holdTrim();
        var budget = new MemoryBudget(16L << 20, null);
        var account = budget.reserveReceive(new SharedMemory.Admission(1, 1, 2, Batch.ENCODING_WORKSPACE,
                0, 0, 0, 1, 1, 65535, SharedMemory.SendSpace.NONE), false);
        long initial = budget.used();
        var batch = new Batch();
        batch.workspace(new WriteWorkspace());
        for (int queued : new int[]{0, 100000, Session.DEFAULT_BATCH}) {
            int capacity = queued == 0 ? Batch.RECORD_ARENA
                    : queued == Session.DEFAULT_BATCH ? Batch.BATCH_ARENA : ReceiveSizes.MAX_BLOCK;
            long before = pool.allocations();
            for (int i = 0; i < 2; i++) {
                BatchFixture.inline(batch, pool, account, queued);
                assertEquals(2, batch.segmentCount(), "Size and one header/payload segment");
                assertEquals(4098, batch.segment(1).remaining());
                assertEquals(before + 1, pool.allocations());
                assertEquals(0, budget.snapshot().idleCache());
                long funded = budget.used();
                assertTrue(funded - initial >= capacity - Batch.RECORD_ARENA);
                var first = batch.retain();
                var last = batch.retain();
                batch.discard();
                first.close();
                assertFalse(batch.ready());
                assertEquals(1, pool.outstanding());
                assertEquals(funded, budget.used());
                assertEquals(0, budget.snapshot().idleCache());
                last.close();
                assertTrue(batch.ready());
                assertEquals(initial, budget.used());
                assertEquals(0, pool.outstanding());
                assertEquals(capacity, budget.snapshot().idleCache());
            }
            if (queued == 0) pool.trim();
            else {
                budget.limit(initial);
                budget.limit(16L << 20);
            }
            assertEquals(0, pool.idleBytes());
        }
        account.close();
        assertEquals(0, budget.used());
    }

    @Test void sharedPressureDrainsAndSuppressesSpareReturns() {
        var pool = new BufferPool(BufferPool.DEFAULT_IDLE_BYTES);
        pool.holdTrim();
        var memory = new io.zmux.internal.memory.MemoryBudget(1, null);
        var healthy = new io.zmux.internal.memory.MemoryBudget(1, null);
        pool.takeRecord(SIZE, memory.cache).unref();
        assertEquals(SIZE, memory.cache.idleBytes());
        assertTrue(memory.tryCharge(1));
        assertEquals(0, pool.idleBytes());
        pool.takeRecord(SIZE, memory.cache).unref();
        assertEquals(0, memory.cache.idleBytes());
        pool.takeRecord(SIZE, healthy.cache).unref();
        long allocated = pool.allocations();
        pool.takeRecord(SIZE, healthy.cache).unref();
        assertEquals(allocated, pool.allocations());
        assertEquals(SIZE, healthy.cache.idleBytes());
        assertFalse(pool.trim());
        assertEquals(0, healthy.cache.idleBytes());
        memory.release(1);
        pool.takeRecord(SIZE, memory.cache).unref();
        assertEquals(SIZE, memory.cache.idleBytes());
    }

    @Test void aBudgetedHotReturnBetweenTheLastScanAndExitKeepsTheTrimmerAlive() {
        var pool = new BufferPool(BufferPool.DEFAULT_IDLE_BYTES);
        var memory = new MemoryBudget(1, null);
        pool.holdTrim();
        assertFalse(pool.trim());
        pool.takeRecord(SIZE, memory.cache).unref();
        assertEquals(SIZE, memory.snapshot().idleCache());
        assertTrue(pool.continueTrim());
        assertFalse(pool.trim());
        assertEquals(0, memory.snapshot().idleCache());
        assertFalse(pool.continueTrim());
    }

    @Test void aTrimReleasesBlocksUnusedForAWholePeriod() {
        var pool = new BufferPool(BufferPool.DEFAULT_IDLE_BYTES);
        pool.holdTrim();
        cycle(pool, 7); // one block in the hot slot, six listed
        long hot = SIZE;
        assertEquals(hot + 6 * SIZE, pool.idleBytes());
        assertTrue(pool.trim(), "blocks returned during the period stay");
        assertEquals(hot + 6 * SIZE, pool.idleBytes());

        cycle(pool, 3); // two listed blocks in use during the period
        assertTrue(pool.trim());
        assertEquals(hot + 2 * SIZE, pool.idleBytes());

        assertFalse(pool.trim(), "an idle period releases the rest");
        assertEquals(hot, pool.idleBytes());
        long allocations = pool.allocations();
        cycle(pool, 1);
        assertEquals(allocations, pool.allocations(), "the hot slot stays");
    }
}
