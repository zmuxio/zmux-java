package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.memory.SharedMemory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class WindowTurnoverTest {
    private static final int M = 65535;
    private static final long W = M + 1;
    private static final long KEEP = ReceiveLayout.STREAM_CHARGE + SendBacking.PREAMBLE_CHARGE;

    private static SharedMemory.Receive reserve(SharedMemory budget, long initial, long cost, long record) {
        return budget.reserveReceive(new SharedMemory.Admission(initial, initial, cost,
                0, 0, 0, 0, 1, 1, record, SharedMemory.SendSpace.NONE), false);
    }

    private record Tick(long creditAt, long advertised, long delivered) {}

    @Test void lastGrantLeavesOneByteAtEveryTurnAndMatchesFixedCredit() {
        for (long cost : new long[]{1, ConnFlow.RECEIVE_COST}) {
            for (long keep : new long[]{0, KEEP}) {
                var fixed = replay(cost, keep, false);
                var growing = replay(cost, keep, true);
                assertEquals(fixed, growing);
                assertEquals(71L * M, growing.getLast().delivered());
            }
        }
    }

    private static List<Tick> replay(long cost, long keep, boolean growth) {
        long initial = growth ? M : W;
        long working = cost == 1 ? 0 : ConnFlow.working(false);
        var budget = new MemoryBudget(working + keep + cost * (W + M) + 1, null);
        var account = cost == 1 ? reserve(budget, initial, cost, M)
                : ConnFlow.reserveInitial(budget, initial, 0, 0, false, M, false);
        account.keepFree(keep);
        long[] clock = {0}, due = {-1};
        var flow = new ConnFlow(initial, () -> due[0] = clock[0], account, false, () -> {});
        var storage = new RecvBuffer.Storage(account);
        var queue = new RecvBuffer();
        var source = new ReadBuf(ByteBuffer.allocate(M), null);
        var output = ByteBuffer.allocate(M);
        var trace = new ArrayList<Tick>();
        try {
            assertEquals(W, flow.windowAllowance());
            if (growth) flow.grow(W);
            flow.maxDataSent(W);
            long delivered = 0;
            for (int tick = 1; tick <= 71; tick++) {
                clock[0] = tick * 100L * Time.MILLISECOND;
                due[0] = -1;
                if (growth) flow.grow(W + 1);
                assertEquals(W, flow.window());
                assertEquals(keep + cost * M + 1, budget.limit() - budget.used());
                assertTrue(flow.received(M));
                if (cost != 1) {
                    // Shift by one byte each round across the actual slab boundaries.
                    source.data().putInt(0, tick);
                    assertEquals(M, queue.insert(storage, delivered, source.data(), 0, M, source));
                    assertTrue(queue.packed());
                }
                flow.buffer(M);
                assertEquals(keep + 1, budget.limit() - budget.used());
                if (keep != 0) {
                    assertEquals(1, account.reserveStreams(1, ReceiveLayout.STREAM_CHARGE, SendBacking.PREAMBLE_CHARGE));
                    assertEquals(1, budget.limit() - budget.used());
                    account.releaseStreams(1, ReceiveLayout.STREAM_CHARGE, SendBacking.PREAMBLE_CHARGE);
                }
                assertEquals(clock[0], due[0]);
                assertEquals(W + (long) tick * M, flow.maxDataValue());
                flow.maxDataSent(flow.maxDataValue());
                int n = cost == 1 ? M : queue.read(delivered, output.clear(), M);
                assertEquals(M, n);
                if (cost != 1) assertEquals(tick, output.getInt(0));
                delivered += n;
                flow.retire(n, n);
                assertEquals(0, flow.pressureSequence());
                trace.add(new Tick(due[0], flow.advertised(), delivered));
            }
            assertTrue(budget.tryCharge(budget.limit() - budget.used()));
            assertTrue(flow.underPressure());
            assertEquals(1, flow.pressureSequence());
            budget.release(keep + cost * M + 1);
            // The paid JVM workspace can keep the account above the recovery threshold.
            flow.releaseReservation();
            assertFalse(budget.pressure());
            assertEquals(2, flow.pressureSequence());
            return trace;
        } finally {
            queue.clear();
            source.unref();
            flow.releaseReservation();
            assertEquals(0, budget.used());
        }
    }

    @Test void sharedMaximumTracksLocalRecordSizeAndReceiverLifetime() {
        var budget = new MemoryBudget(32L << 20, null);
        var small = receiver(budget, 16382);
        var large = receiver(budget, M);
        var peer = receiver(budget, M);
        try {
            long start = small.conn.window();
            long cost = ConnFlow.RECEIVE_COST;
            long room = KEEP + (M + 7) * cost + 1;
            budget.limit(budget.used() + room);
            assertEquals(start + 7, small.conn.windowAllowance());
            peer.finishClose();
            budget.limit(budget.used() + room);
            assertEquals(start + 7, small.conn.windowAllowance());
            large.conn.bufferCap(20000);
            assertTrue(large.conn.received(5000));
            large.conn.buffer(5000);
            assertEquals(start + M + 7 - 5000 - 16382, small.conn.windowAllowance());
            large.conn.bufferCap(30000);
            assertEquals(start + M + 7 - 30000, small.conn.windowAllowance());
            large.finishClose();
            budget.limit(budget.used() + room);
            assertEquals(start + M + 7 - 16382, small.conn.windowAllowance());
            small.conn.grow(small.conn.windowAllowance());
            assertEquals(KEEP + cost * 16382 + 1, budget.limit() - budget.used());
        } finally {
            small.finishClose();
            large.finishClose();
            peer.finishClose();
        }
        assertEquals(0, budget.used());
    }

    private static Session receiver(SharedMemory budget, int size) {
        var builder = CoreConfig.builder().budget(budget).windowPredicate(true);
        builder.local().maxRecordSize = size;
        builder.local().maxStreamsBidi = builder.local().maxStreamsUni = 0;
        return new Session(builder.build(), 0);
    }

    @Test void predicateRequotesAtDeliveryAndGrantEvenWithoutAPressureEdge() {
        var budget = new MemoryBudget(32L << 20, null);
        var s = receiver(budget, M);
        try {
            long boundary = budget.used() + KEEP + M * ConnFlow.RECEIVE_COST + 1;
            long start = s.conn.window();
            budget.limit(boundary + 20);
            s.tuner.growConn(start + 100, null);
            assertEquals(-1, s.tuner.proposal(), "do not propose a truncated increase");
            s.tuner.growConn(start + 10, null);
            budget.limit(boundary + 10);
            assertEquals(-1, s.tuner.proposal(), "the full step no longer fits at delivery");
            s.tuner.growConn(start + 5, null);
            assertEquals(start + 5, s.tuner.proposal());
            budget.limit(boundary + 2);
            s.tuner.applyProposal(start + 5, true);
            assertEquals(start, s.conn.window(), "approval cannot spend a smaller grant");
            assertEquals(start + 1, s.conn.windowAllowance());
            budget.limit(boundary);
            s.tuner.growConn(start + 1, null);
            assertEquals(-1, s.tuner.proposal());
            budget.limit(boundary + 2);
            s.tuner.growConn(start + 1, null);
            assertEquals(start + 1, s.tuner.proposal());
            s.tuner.applyProposal(start + 1, true);
            assertEquals(start + 1, s.conn.window());
            assertEquals(0, s.conn.pressureSequence());
        } finally { s.finishClose(); }
    }

    @Test void onlyPaidPositionsReduceTurnoverAndHeldCreditGetsFirstUseOfNewFunds() {
        var budget = new MemoryBudget(1000, null);
        var listener = budget.register(12);
        var account = reserve(listener, 100, 2, 10);
        var flow = new ConnFlow(100, () -> {}, account, false, () -> {});
        try {
            flow.bufferCap(12);
            assertTrue(flow.received(14));
            flow.buffer(14); // Six paid, six awaiting funding and two beyond the cap.
            assertEquals(106, flow.maxDataValue());
            assertEquals(212, budget.used());
            assertEquals(100, flow.windowAllowance());
            listener.growth(26);
            assertEquals(101, flow.windowAllowance());
            assertEquals(112, flow.maxDataValue());
            flow.bufferCap(20);
            assertEquals(113, flow.maxDataValue());
            listener.growth(42);
            flow.grow(flow.windowAllowance());
            assertEquals(101, flow.window());
            assertEquals(115, flow.maxDataValue());
            assertEquals(230, budget.used());
            assertTrue(flow.received(6));
            flow.buffer(6);
            assertEquals(121, flow.maxDataValue());
            assertEquals(242, budget.used());
            assertEquals(0, flow.pressureSequence());
        } finally { flow.releaseReservation(); }
    }

    @Test void repriceAtCapChangesWithoutLosingHeldOrAlreadyReleasedCredit() {
        var budget = new MemoryBudget(1000, null);
        var listener = budget.register(12);
        var account = reserve(listener, 100, 2, 10);
        var flow = new ConnFlow(100, () -> {}, account, false, () -> {});
        var other = reserve(budget, 100, 1, 1);
        try {
            flow.bufferCap(12);
            assertTrue(flow.received(14));
            flow.buffer(14);
            assertEquals(106, flow.maxDataValue());
            // Six positions are paid. Eight held positions do not reduce the
            // price of the six still eligible under this cap.
            assertEquals(100 + 1000 - 312 - 12 - 1, other.windowAllowance());
            flow.bufferCap(4);
            listener.growth(100);
            assertEquals(106, flow.maxDataValue());
            assertEquals(100 + 1000 - 312 - 1 - 1, other.windowAllowance());
            flow.bufferCap(9);
            assertEquals(109, flow.maxDataValue());
            assertEquals(318, budget.used());
            // A pending grant must not capture the same position between
            // retirement and the release of a consumed held byte.
            budget.limit(319);
            Object key = new Object();
            other.register(key, 2, 2, 0, false, () -> fail("turnover is still in use"));
            flow.retire(1, 1);
            assertEquals(110, flow.maxDataValue());
            assertEquals(318, budget.used());
            other.withdraw(key);
            flow.retire(13, 13);
            assertEquals(114, flow.maxDataValue());
            assertEquals(300, budget.used());
            assertEquals(0, flow.pressureSequence());
        } finally {
            other.close();
            flow.releaseReservation();
        }
    }

    @Test void approvalCannotBypassACapReachedDuringTheCallback() {
        var budget = new MemoryBudget(32L << 20, null);
        var s = receiver(budget, M);
        try {
            long start = s.conn.window();
            s.tuner.growConn(start + 1, null);
            assertEquals(start + 1, s.tuner.proposal());
            s.conn.bufferCap(10);
            assertTrue(s.conn.received(10));
            s.conn.buffer(10);
            s.tuner.applyProposal(start + 1, true);
            assertEquals(start, s.conn.window());
            s.conn.retire(5, 5);
            s.tuner.growConn(start + 1, null);
            assertEquals(-1, s.tuner.proposal());
            s.conn.retire(1, 1);
            s.tuner.growConn(start + 1, null);
            assertEquals(start + 1, s.tuner.proposal());
            s.tuner.applyProposal(start + 1, true);
            assertEquals(start + 1, s.conn.window());
        } finally { s.finishClose(); }
    }

    @Test void anUnrepresentableTurnCannotWrapIntoAnAllowance() {
        var budget = new MemoryBudget(Long.MAX_VALUE - 1, null);
        var account = reserve(budget, 100, 4, Long.MAX_VALUE);
        try {
            assertEquals(100, account.windowAllowance());
            assertEquals(100, account.growWindow(101));
            assertEquals(400, budget.used());
            assertEquals(0, account.pressureSequence());
        } finally { account.close(); }
    }

    @Test void listenerProtectsItsOwnRecordEvenWhenHostIsUnlimited() {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var listener = budget.register(47);
        var small = reserve(listener, 100, 4, 10);
        var large = reserve(budget, 100, 4, M);
        try {
            assertEquals(101, small.windowAllowance());
            assertEquals(101, small.growWindow(small.windowAllowance()));
            assertEquals(111, small.renew(101, 111, 1000, 10));
            assertEquals(844, budget.used());
            listener.growth(-1);
            small.keepFree(Long.MAX_VALUE);
            assertEquals(200, small.growWindow(200));
            budget.limit(budget.used() + 100);
            assertEquals(200, small.windowAllowance());
            assertEquals(0, small.pressureSequence());
        } finally {
            small.close();
            large.close();
        }
    }
}
