package io.zmux.internal.core;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveLoans;
import io.zmux.internal.memory.MemoryBudget;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class LedgerCutTest {
    @Test void twoOwnersMaintainTheSameGenerationWithoutPublishingStats() throws Exception {
        var budget = new MemoryBudget(24L << 20, null);
        var ends = CounterSemanticsTest.establishedPair(b -> b.budget(budget).datagrams(true));
        try {
            var a = ends[0];
            var b = ends[1];
            var stream = a.streams.openStream(true);
            assertEquals(51, a.send.write(stream, ByteBuffer.allocate(51), false));
            b.dg.received(null, new byte[37]);
            var cut = budget.snapshot();
            assertEquals(51, cut.sendBuffered());
            assertEquals(37, cut.datagramReceiveBytes());
            assertEquals(1, cut.datagramReceiveEntries());
            var left = a.statsSnapshot().gauges().memory();
            var right = b.statsSnapshot().gauges().memory();
            assertEquals(cut.generation(), left.generation());
            assertEquals(cut.generation(), right.generation());
            assertEquals(cut.committed(), left.committed() + right.committed());
            assertEquals(cut.netReleasable(), left.netReleasable() + right.netReleasable());
            assertEquals(cut, budget.snapshot());
            assertEquals(37, b.dg.receive().length);
            assertEquals(0, budget.snapshot().datagramReceiveBytes());
            assertTrue(budget.snapshot().generation() > cut.generation());
            assertEquals(37, cut.datagramReceiveBytes());
            long before = budget.used();
            a.finishClose();
            assertEquals(left.netReleasable(), before - budget.used());
        } finally { for (var end : ends) end.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void admissionAndReleaseOfAQueuedLoanAreIndependentOfItsAliases() {
        var budget = new MemoryBudget(16L << 20, null);
        var owner = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535);
        var loans = new ReceiveLoans(8192, 3, owner, null);
        var root = new ReadBuf(ByteBuffer.allocate(8192), null);
        assertTrue(owner.reserve(8192));
        root.prepaid(owner, false);
        var first = loans.acquire(root, false);
        var second = loans.acquire(root, false);
        root.unref();
        var cut = budget.snapshot();
        assertEquals(8192 + 2 * ReceiveLoans.DESCRIPTOR, cut.committed() - cut.netReleasable());
        first.unref();
        var remaining = budget.snapshot();
        assertEquals(8192 + ReceiveLoans.DESCRIPTOR, remaining.committed() - remaining.netReleasable());
        owner.close();
        assertEquals(remaining.netReleasable(), remaining.committed() - budget.used());
        second.unref();
        assertEquals(0, budget.used());
    }

    @Test void multipleProviderHandlesPinTheEntireDirectionExactlyOnce() {
        var budget = new MemoryBudget(8L << 20, null);
        var account = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535);
        long base = budget.used();
        assertEquals(1, account.reserveStreams(1, 0, SendBacking.FLOOR));
        var backing = new SendBacking(null, account, SendBacking.FLOOR);
        var first = backing.block();
        var second = backing.block();
        assertEquals(budget.used(), budget.snapshot().netReleasable());
        var batch = new Batch();
        batch.pin(new Pin(first));
        batch.pin(new Pin(second));
        var one = batch.retain();
        var two = batch.retain();
        var cut = budget.snapshot();
        assertEquals(base, cut.netReleasable());
        first.unref();
        second.unref();
        batch.discard();
        backing.close(() -> {});
        account.close();
        assertEquals(cut.netReleasable(), cut.committed() - budget.used());
        assertEquals(0, budget.snapshot().netReleasable());
        one.close();
        assertEquals(SendBacking.FLOOR, budget.used());
        long previous = budget.snapshot().generation();
        two.close();
        var after = budget.snapshot();
        assertTrue(after.generation() > previous);
        assertEquals(after.generation(), account.snapshot().generation());
        assertEquals(0, after.committed());
        two.close();
        assertEquals(after, budget.snapshot());
    }

    @Test void movedPacketAndBorrowSurviveCloseAndFinalRefundAdvancesTheCut() {
        var budget = new MemoryBudget(16L << 20, null);
        var owner = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535);
        var loans = new ReceiveLoans(8192, 3, owner, null);
        assertTrue(owner.reserve(1234));
        var root = new ReadBuf(ByteBuffer.allocate(1234), null);
        root.prepaid(owner, false);
        var loan = loans.acquire(root, true);
        assertNotNull(loan);
        var cut = budget.snapshot();
        assertEquals(cut.committed() - 1234 - ReceiveLoans.DESCRIPTOR, cut.netReleasable());
        owner.close();
        assertEquals(cut.netReleasable(), cut.committed() - budget.used());
        long generation = budget.snapshot().generation();
        loan.unref();
        assertEquals(0, budget.used());
        assertTrue(budget.snapshot().generation() > generation);
        assertEquals(0, budget.snapshot().loaned());
    }
}
