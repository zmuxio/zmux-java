package io.zmux.internal.core;

import io.zmux.DatagramSendOptions;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveLoans;
import io.zmux.internal.buffer.WriteWorkspace;
import io.zmux.internal.memory.MemoryBudget;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class OwnershipTransactionTest {
    @Test void frozenRootRefusesNewAliasesAndInsufficientFundingRestoresBothOwners() {
        for (boolean packed : new boolean[]{false, true}) {
            var a = new MemoryBudget(16L << 20, null);
            var b = new MemoryBudget(16L << 20, null);
            var from = ConnFlow.reserveInitial(a, 16384, 0, 0, false, 65535);
            var to = ConnFlow.reserveInitial(b, 16384, 0, 0, false, 65535);
            var writer = new SendBacking(null, to, 0);
            long baseA = a.used(), baseB = b.used();
            var storage = new RecvBuffer.Storage(from);
            var data = ByteBuffer.allocate(8192).put(0, (byte) 31);
            var root = packed ? storage.detach(data, 0, 8192) : new ReadBuf(data, null);
            if (!packed) {
                assertTrue(from.reserve(root.capacity()));
                root.prepaid(from, false);
            }
            var returned = new AtomicInteger();
            var loans = new ReceiveLoans(8192, 4, from, () -> {
                assertEquals(0, a.snapshot().loaned());
                assertEquals(8192, b.snapshot().foreign());
                assertEquals(1, root.refs());
                returned.incrementAndGet();
            });
            assertSame(root, loans.transfer(root, true, ignored -> true));
            b.limit(baseB + 8192 + SendBacking.VIEW_CHARGE - 1);
            var source = a.snapshot();
            var destination = b.snapshot();
            try (var move = root.exclusive()) {
                assertNotNull(move);
                assertFalse(root.tryRef());
                assertNull(loans.acquire(root, false));
                assertNull(root.exclusive());
                assertThrows(IllegalStateException.class, root::data);
                assertFalse(move.commit(writer, SendBacking.VIEW_CHARGE));
            }
            assertEquals(0, returned.get());
            assertEquals(31, root.data().get(0));
            assertEquals(source, a.snapshot());
            assertEquals(destination, b.snapshot());
            b.limit(b.limit() + 1);
            assertTrue(writer.reserveSlice(root));
            assertEquals(1, returned.get());
            assertEquals(0, storage.bytes());
            assertEquals(baseA, a.used());
            assertEquals(b.limit(), b.used());
            assertEquals(0, a.snapshot().datagramBacking());
            assertTrue(root.coveredBy(writer));
            assertFalse(root.coveredBy(from));
            writer.releaseSlice();
            from.close();
            to.close();
            assertEquals(0, a.used());
            assertEquals(8192, b.used());
            root.unref();
            assertEquals(0, b.used());
        }
    }

    @Test void newLoanWinsBeforeFreezeAndLastAliasMakesTransferEligibleAgain() {
        var a = new MemoryBudget(1L << 20, null);
        var b = new MemoryBudget(1L << 20, null);
        var source = ConnFlow.reserveInitial(a, 16384, 0, 0, false, 65535);
        var target = ConnFlow.reserveInitial(b, 16384, 0, 0, false, 65535);
        var data = new ReadBuf(ByteBuffer.allocate(32), null);
        assertTrue(source.reserve(32));
        data.prepaid(source, false);
        var loans = new ReceiveLoans(32, 2, source, null);
        assertSame(data, loans.transfer(data, true, value -> true));
        var alias = loans.acquire(data, false);
        assertNotNull(alias);
        var send = new SendBacking(null, target, 0);
        var cut = a.snapshot();
        assertNull(data.exclusive());
        assertFalse(send.reserveSlice(data));
        assertEquals(cut, a.snapshot());
        assertSame(data.data(), alias.data());
        alias.unref();
        assertTrue(send.reserveSlice(data));
        assertEquals(0, a.snapshot().loaned());
        send.releaseSlice();
        data.unref();
        source.close();
        target.close();
        assertEquals(0, a.used() + b.used());
    }

    @Test void destinationCloseBetweenFreezeAndDecisionRollsBackEveryCharge() {
        var a = new MemoryBudget(1L << 20, null);
        var b = new MemoryBudget(1L << 20, null);
        var source = ConnFlow.reserveInitial(a, 16384, 0, 0, false, 65535);
        var target = ConnFlow.reserveInitial(b, 16384, 0, 0, false, 65535);
        var root = new ReadBuf(ByteBuffer.allocate(512), null);
        assertTrue(source.reserve(512));
        root.prepaid(source, false);
        var loans = new ReceiveLoans(512, 1, source, null);
        assertSame(root, loans.transfer(root, true, value -> true));
        var before = a.snapshot();
        try (var move = root.exclusive()) {
            assertNotNull(move);
            target.close();
            assertFalse(move.commit(new SendBacking(null, target, 0), SendBacking.VIEW_CHARGE));
        }
        assertEquals(before, a.snapshot());
        assertEquals(0, b.used());
        assertEquals(1, root.refs());
        root.unref();
        source.close();
        assertEquals(0, a.used());
    }

    @Test void evictionAndGrantPublishTogetherAndARejectedOriginalChangesNothing() throws Exception {
        var budget = new MemoryBudget(16L << 20, null);
        var session = new Session(CoreConfig.builder().budget(budget).datagrams(true).datagramSendQueue(1).build(), 0);
        try {
            var dg = session.dg;
            dg.enqueueSingle(null, 0, new byte[81], Time.NEVER, DatagramSendOptions.INHERIT, null);
            budget.limit(budget.used() + Datagrams.ENTRY_BYTES + 44);
            var before = budget.snapshot();
            var error = assertThrows(CoreException.class, () ->
                    dg.enqueueSingle(null, 0, new byte[45], Time.NEVER, DatagramSendOptions.INHERIT, null));
            assertEquals(CoreException.Reason.MEMORY_BUDGET, error.reason());
            assertEquals(before, budget.snapshot());
            assertEquals(0, session.stats().datagramSendDrops(CoreException.DatagramDrop.QUEUE_OVERFLOW));
            dg.enqueueSingle(null, 0, new byte[44], Time.NEVER, DatagramSendOptions.INHERIT, null);
            var after = budget.snapshot();
            assertEquals(before.generation() + 1, after.generation());
            assertEquals(44, after.datagramSendBytes());
            assertEquals(Datagrams.ENTRY_BYTES, after.datagramMetadata());
            assertEquals(before.committed() - 37, after.committed());
            assertEquals(1, session.stats().datagramSendDrops(CoreException.DatagramDrop.QUEUE_OVERFLOW));
            assertEquals(1, dg.sendSnapshot().queued());
        } finally { session.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void shapingFundsConcurrentLayoutsOrFallsBackBeforeStaging() {
        for (int envelope : new int[]{0, 256}) {
            var budget = new MemoryBudget(16L << 20, null);
            var owner = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535);
            var conn = new ConnFlow(16384, () -> {}, owner, false, () -> {});
            long idle = budget.used();
            int max = 65543 + envelope;
            long extra = max + ((max + 255L) / 256 * 2 - 16) * 512;
            for (int delta : new int[]{-1, 0}) {
                var batch = new Batch();
                batch.workspace(new WriteWorkspace());
                budget.limit(idle + extra + delta);
                assertTrue(batch.beginEncoding(0, 0));
                assertEquals(max, batch.fund(conn, max, envelope, true));
                assertEquals(delta == 0, batch.canStage());
                assertEquals(idle + (delta == 0 ? extra : 0), budget.used());
                var retained = batch.retain();
                batch.discard();
                assertEquals(idle + (delta == 0 ? extra : 0), budget.used());
                retained.close();
                assertEquals(idle, budget.used());
            }
            owner.close();
            assertEquals(0, budget.used());
        }
    }
}
