package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveLoans;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ReceiveOwnershipTest {
    @Test void oldestFittingRequestProtectsGrowthAndWithdrawalPassesTheTurn() {
        var ledger = new io.zmux.internal.memory.MemoryBudget(2L << 20, null);
        var a = ConnFlow.reserveInitial(ledger, 16384, 0, 0, false, 65535, false);
        var b = ConnFlow.reserveInitial(ledger, 16384, 0, 0, false, 65535, false);
        long held = ledger.limit() - ledger.used();
        assertTrue(ledger.tryCharge(held));
        var seen = new java.util.ArrayList<Integer>();
        Object first = new Object(), cancelled = new Object(), last = new Object();
        a.register(first, 80, 80, 0, false, () -> seen.add(1));
        a.register(cancelled, 40, 40, 0, false, () -> seen.add(2));
        b.register(last, 40, 40, 0, false, () -> seen.add(3));
        a.withdraw(cancelled);
        ledger.release(39);
        assertFalse(b.grow(1));
        assertTrue(seen.isEmpty());
        ledger.release(41);
        assertEquals(java.util.List.of(1), seen);
        a.withdraw(first);
        assertEquals(java.util.List.of(1, 3), seen);
        assertFalse(b.grow(80));
        assertEquals(40, b.offered(last));
        b.withdraw(last);
        assertTrue(ledger.pressure());
        assertFalse(b.grow(80));
        ledger.release(held - 80);
        assertFalse(ledger.pressure());
        assertTrue(b.grow(80));
        b.releaseView(80);
        a.close();
        b.close();
        assertEquals(0, ledger.used());
    }

    @Test void equalAmountsWakeOneAtATimeAndLimitChangesReclassify() {
        var ledger = new io.zmux.internal.memory.MemoryBudget(2L << 20, null);
        var a = ConnFlow.reserveInitial(ledger, 16384, 0, 0, false, 65535, false);
        long price = ledger.used();
        ledger.limit(price + 80);
        assertTrue(ledger.tryCharge(80));
        var seen = new java.util.ArrayList<Integer>();
        Object[] keys = {null, new Object(), new Object(), new Object()};
        for (int i = 1; i <= 3; i++) {
            int number = i;
            a.register(keys[i], 40, 40, 0, false, () -> seen.add(number));
        }
        ledger.release(40);
        assertEquals(java.util.List.of(1), seen);
        assertFalse(a.reserve(40));
        assertTrue(a.claim(keys[1], 40, io.zmux.internal.memory.SharedMemory.Receive.Use.PACKET));
        ledger.release(40);
        assertEquals(java.util.List.of(1, 2), seen);
        assertFalse(a.reserve(40));
        assertTrue(a.claim(keys[2], 40, io.zmux.internal.memory.SharedMemory.Receive.Use.PACKET));
        a.release(80);
        assertEquals(java.util.List.of(1, 2, 3), seen);
        a.withdraw(keys[3]);
        assertTrue(ledger.tryCharge(20));
        a.register(new Object(), 80, 80, 0, false, () -> seen.add(4));
        ledger.limit(price + 20);
        assertEquals(4, seen.size());
        assertEquals(io.zmux.internal.memory.SharedMemory.Decision.IMPOSSIBLE, a.decide(80, 80));
        ledger.release(20);
        a.close();
        assertEquals(io.zmux.internal.memory.SharedMemory.Decision.ENDED, a.decide(1, 1));
    }

    @Test void smallRefundsAccumulateAfterOneBypassAndCancellationRemovesProtection() {
        for (boolean cancel : new boolean[]{false, true}) {
            var budget = new io.zmux.internal.memory.MemoryBudget(4L << 20, null);
            var a = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
            long base = budget.used();
            budget.limit(base + 128);
            assertTrue(budget.tryCharge(128));
            Object large = new Object();
            var seen = new java.util.ArrayList<Integer>();
            a.register(large, 96, 96, 0, false, () -> seen.add(0));
            for (int i = 1; i <= 4; ++i) {
                int id = i;
                a.register(new Object(), 32, 32, 0, false, () -> seen.add(id));
            }
            budget.release(32);
            assertEquals(java.util.List.of(1), seen);
            for (int i = 0; i < 64; ++i) {
                budget.release(1);
                assertEquals(budget.limit() - i - 1, budget.used());
                assertEquals(i + 1, budget.snapshot().protectedBytes());
                assertEquals(0, a.offered(large));
                assertFalse(budget.tryCharge(1));
            }
            if (cancel) {
                a.withdraw(large);
                assertEquals(java.util.List.of(1, 2, 3), seen);
            }
            budget.release(32);
            assertEquals(cancel ? java.util.List.of(1, 2, 3, 4) : java.util.List.of(1, 0), seen);
            assertEquals(cancel ? 0 : 96, a.offered(large));
            a.close();
            assertEquals(0, budget.used());
        }
    }

    @Test void grantCannotBeStolenAndBothCancellationOrdersPassExactlyOneTurn() {
        var use = io.zmux.internal.memory.SharedMemory.Receive.Use.VIEW;
        for (boolean cancelFirst : new boolean[]{true, false}) {
            var budget = new io.zmux.internal.memory.MemoryBudget(4L << 20, null);
            var a = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
            var b = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
            long base = budget.used();
            budget.limit(base + 40);
            assertTrue(budget.tryCharge(40));
            Object first = new Object(), second = new Object(), last = new Object();
            var seen = new java.util.ArrayList<Integer>();
            a.register(first, 40, 40, 0, false, () -> {
                assertEquals(base + 40, budget.snapshot().committed());
                assertFalse(budget.tryCharge(1));
                assertFalse(b.claim(first, 40, use));
                assertFalse(a.claim(first, 39, use));
                seen.add(1);
            });
            b.register(second, 40, 40, 0, false, () -> seen.add(2));
            b.register(last, 40, 40, 0, false, () -> seen.add(3));
            // Redundant registration during a concurrent owner turn retains FIFO age.
            b.register(second, 40, 40, 0, false, () -> fail("reordered"));
            budget.release(40);
            assertEquals(java.util.List.of(1), seen);
            if (cancelFirst) a.withdraw(first);
            assertEquals(!cancelFirst, a.claim(first, 40, use));
            a.withdraw(first);
            if (!cancelFirst) {
                assertEquals(0, b.offered(second));
                a.releaseView(40);
            }
            assertEquals(40, b.offered(second));
            assertFalse(b.claim(last, 40, use));
            b.withdraw(second);
            assertEquals(java.util.List.of(1, 2, 3), seen);
            assertEquals(40, b.offered(last));
            assertEquals(base + 40, budget.used());
            b.close(); // Never claimed, including a late callback.
            assertFalse(b.claim(last, 40, use));
            a.close();
            assertEquals(0, budget.used());
        }
    }

    @Test void cancellationInsideDeliveryReassignsBeforeAStaleWakeCanRun() {
        var budget = new io.zmux.internal.memory.MemoryBudget(4L << 20, null);
        var a = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
        budget.limit(budget.used() + 80);
        assertTrue(budget.tryCharge(80));
        Object first = new Object(), stale = new Object(), next = new Object();
        var seen = new java.util.ArrayList<Integer>();
        a.register(first, 40, 40, 0, false, () -> { seen.add(1); a.withdraw(stale); });
        a.register(stale, 40, 40, 0, false, () -> fail("cancelled in the same batch"));
        a.register(next, 40, 40, 0, false, () -> seen.add(3));
        budget.release(80);
        assertEquals(java.util.List.of(1, 3), seen);
        assertEquals(40, a.offered(first));
        assertEquals(40, a.offered(next));
        a.close();
        assertEquals(0, budget.used());
    }

    @Test void irrevocableSelfDependencyIsTerminalAndDoesNotOccupyTheIndex() {
        var budget = new io.zmux.internal.memory.MemoryBudget(4L << 20, null);
        var a = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
        budget.limit(budget.used() + 80);
        assertTrue(a.reserveView(80));
        Object self = new Object(), other = new Object();
        var seen = new java.util.ArrayList<Integer>();
        a.register(self, 40, 40, 80, false, () -> seen.add(1));
        a.register(other, 40, 40, 0, false, () -> seen.add(2));
        assertEquals(java.util.List.of(1), seen);
        assertEquals(0, a.offered(self));
        a.releaseView(80);
        assertEquals(java.util.List.of(1, 2), seen);
        a.close();
        assertEquals(0, budget.used());
    }

    @Test void carrierAttributionMovesOnceAndItsProviderRemainsCharged() {
        var ledger = new io.zmux.internal.memory.MemoryBudget(16L << 20, null);
        Object identity = new Object();
        var first = ledger.acquireCarrier(identity, 4096, 200);
        var second = ledger.acquireCarrier(identity, 8192, 300);
        var one = ConnFlow.reserveInitial(ledger, 16384, 0, 0, false, 65535, false);
        var two = ConnFlow.reserveInitial(ledger, 16384, 0, 0, false, 65535, false);
        first.bind(one);
        second.bind(two);
        first.bind(one);
        assertEquals(8392, one.snapshot().carrierCommitted());
        assertEquals(300, two.snapshot().carrierCommitted());
        assertEquals(ledger.used(), one.snapshot().committed() + two.snapshot().committed());
        assertEquals(8192, ledger.snapshot().carrierBacking());
        first.run();
        first.run();
        assertEquals(0, one.snapshot().carrierCommitted());
        assertEquals(8492, two.snapshot().carrierCommitted());
        assertEquals(ledger.used(), one.snapshot().committed() + two.snapshot().committed());
        one.close();
        two.close();
        assertEquals(8492, ledger.used());
        assertEquals(0, ledger.snapshot().netReleasable());
        second.run();
        assertEquals(0, ledger.used());
    }

    @Test void oneRefundDoesNotCascadeThroughAllEqualBackingWaits() {
        var budget = new io.zmux.internal.memory.MemoryBudget(2L << 20, null);
        var account = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
        int price = SendBacking.BLOCK_CHARGE;
        var conn = new ConnFlow(16384, () -> {}, account, false, () -> {});
        budget.limit(budget.used() + price);
        assertTrue(budget.tryCharge(price));
        var writers = new SendBacking[20];
        assertTrue(account.sendBlocks(null, 4, 4, price, true, false) == 4, "the send space is in use");
        var sequence = new java.util.ArrayList<Integer>();
        for (int i = 0; i < writers.length; i++) {
            int index = i;
            var stream = new Stream(true, true);
            stream.snd.credit(1);
            writers[i] = new SendBacking(conn, account, stream.snd, false);
            writers[i].waitForBacking(writers[i].minimum(null, 1, 0, 0), () -> sequence.add(index));
        }
        writers[1].cancelWait(null);
        budget.release(price);
        assertEquals(java.util.List.of(0), sequence);
        var first = writers[0].block();
        assertNotNull(first);
        first.unref();
        assertEquals(java.util.List.of(0, 2), sequence);
        account.releaseSend(4L * price);
        account.close();
        assertEquals(0, budget.used());
    }

    @Test void aReceiptCannotWaitForItsOwnRefundOrItsOwnSendingDirection() {
        var ledger = new io.zmux.internal.memory.MemoryBudget(2L << 20, null);
        var account = ConnFlow.reserveInitial(ledger, 16384, 0, 0, false, 65535, false);
        var reply = new SendBacking(null, account, null, false);
        var receipt = new io.zmux.internal.buffer.CarrierCharge(4096, false, ignored -> {});
        ledger.limit(ledger.used() + SendBacking.BLOCK_CHARGE);
        assertTrue(reply.prepareReceipt(receipt));
        assertTrue(reply.impossible(reply.minimum(null, 5 * SendBacking.BLOCK_BYTES, 0, receipt.heldBytes())));
        assertFalse(reply.impossible(reply.minimum(null, 1, 0, receipt.heldBytes())), "the send space backs it");
        receipt.release();
        ledger.limit(ledger.used() + SendBacking.PREAMBLE_CHARGE);
        assertEquals(1, account.reserveStreams(1, 0, SendBacking.PREAMBLE_CHARGE));
        var local = new SendBacking(null, account, null, true);
        assertTrue(local.impossible(SendBacking.Need.receipt(256)));
        local.close(() -> {});
        account.close();
        assertEquals(0, ledger.used());
    }

    @Test void sameDomainMoveNeedsOnlyTheViewAndCarriesTheRootPastSourceClose() {
        var budget = new io.zmux.internal.memory.MemoryBudget(2L << 20, null);
        var source = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
        var destination = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
        var send = new SendBacking(null, destination, null, false);
        var loans = new ReceiveLoans(8192, 4, source);
        var root = new ReadBuf(ByteBuffer.allocate(8192), null);
        assertTrue(source.reserve(8192));
        root.prepaid(source, false);
        assertSame(root, loans.transfer(root, true, ignored -> true));
        budget.limit(budget.used() + SendBacking.VIEW_CHARGE);
        assertTrue(send.reserveSlice(root));
        assertEquals(budget.limit(), budget.used());
        assertEquals(0, source.snapshot().datagramBacking());
        assertEquals(8192, destination.snapshot().foreign());
        assertEquals(0, source.snapshot().loaned());
        assertEquals(budget.used(), source.snapshot().committed() + destination.snapshot().committed());
        source.close();
        assertEquals(destination.snapshot().committed(), budget.used());
        send.releaseSlice();
        destination.close();
        assertEquals(8192, budget.used());
        root.unref();
        assertEquals(0, budget.used());
    }

    @Test void exclusiveSpliceTransfersOnlyAfterDestinationFundingAndAliasesNeverMove() {
        var a = new io.zmux.internal.memory.MemoryBudget(16L << 20, null);
        var b = new io.zmux.internal.memory.MemoryBudget(16L << 20, null);
        var source = ConnFlow.reserveInitial(a, 16384, 0, 0, false, 65535, false);
        var target = ConnFlow.reserveInitial(b, 16384, 0, 0, false, 65535, false);
        var send = new SendBacking(null, target, null, false);
        long before = a.used(), other = b.used();
        var loans = new ReceiveLoans(8192, 4, source);
        var data = new ReadBuf(ByteBuffer.allocate(8192), null);
        assertTrue(source.reserve(8192));
        data.prepaid(source, false);
        var transferred = loans.transfer(data, true, ignored -> true);
        assertSame(data, transferred);
        b.limit(other + 8192 + SendBacking.VIEW_CHARGE - 1);
        assertFalse(send.reserveSlice(data));
        assertEquals(other, b.used());
        assertEquals(before + 8192, a.used());
        b.limit(Long.MAX_VALUE);
        data.ref();
        assertFalse(send.reserveSlice(data));
        data.unref();
        assertTrue(send.reserveSlice(data));
        assertEquals(8192, b.snapshot().foreign());
        assertEquals(before, a.used());
        assertEquals(0, source.snapshot().loaned());
        send.releaseSlice();
        source.close();
        target.close();
        assertEquals(8192, b.used());
        assertEquals(0, a.used());
        data.unref();
        assertEquals(0, b.used());
    }

    @Test void peerDirectionConvertsMetadataInPlaceAndItsReplyNeedsNoBudget() throws Exception {
        var ledger = new io.zmux.internal.memory.MemoryBudget(16L << 20, null);
        var session = new Session(CoreConfig.builder().role(CoreConfig.Role.RESPONDER).budget(ledger).build(), 0);
        try {
            var before = ledger.snapshot();
            var peer = session.streams.lookup(0, true);
            var after = session.statsSnapshot().gauges().memory();
            long state = ReceiveLayout.STREAM_CHARGE + SendBacking.REPLY_METADATA;
            assertEquals(before.committed(), after.committed());
            assertEquals(before.metadataReserve() - state, after.metadataReserve());
            assertEquals(before.liveUniqueBacking() + state, after.liveUniqueBacking());
            ledger.limit(ledger.used());
            assertEquals(0, session.send.write(peer, ByteBuffer.allocate(1), false), "it waits for credit");
            StreamSend.raiseCredit(peer, 1);
            assertEquals(1, session.send.write(peer, ByteBuffer.allocate(2), false));
            assertEquals(ledger.limit(), ledger.used());
        } finally { session.finishClose(); }
        assertEquals(0, ledger.used());
    }

    @Test void selectiveAckCountsOneWholeRootAndPrefixDropsThePin() throws Exception {
        var ledger = new io.zmux.internal.memory.MemoryBudget(16L << 20, null);
        var ends = CounterSemanticsTest.establishedPair(builder -> builder.budget(ledger));
        var s = ends[0];
        try {
            var stream = s.streams.lookup(1, true);
            assertEquals(4096, s.send.write(stream, ByteBuffer.allocate(4096), false));
            var batch = new Batch();
            assertTrue(s.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 0));
            s.writeDone(batch, null, 0);
            for (int i : new int[] {1, 3, 1}) {
                s.mp().retention.acked(FrameDesc.stream(stream.id, i, 1, false));
                assertEquals(SendBacking.BLOCK_BYTES, s.statsSnapshot().gauges().memory().gapPinned());
            }
            s.mp().retention.acked(FrameDesc.stream(stream.id, 0, 4, false));
            assertEquals(0, s.statsSnapshot().gauges().memory().gapPinned());
        } finally { for (var end : ends) end.finishClose(); }
        assertEquals(0, ledger.used());
    }

    @Test void aSecondLeaseOfTheSameRootNeedsItsOwnSlot() throws Exception {
        var storage = new RecvBuffer.Storage(null);
        var incoming = new RecvBuffer();
        var loans = new ReceiveLoans(256, 1);
        var root = new ReadBuf(ByteBuffer.allocate(256).put(0, (byte) 7).put(1, (byte) 8), null);
        incoming.insert(storage, 0, root.data(), 0, 2, root);
        root.unref();
        var first = incoming.borrow(0, 1, loans);
        first.buf().ref(); // A forwarded lease lives through its final send holder.
        try {
            first.buf().unref();
            assertEquals(CoreException.Reason.CHUNK_BUDGET,
                    assertThrows(CoreException.class, () -> incoming.borrow(1, 1, loans)).reason());
            ByteBuffer ordinary = ByteBuffer.allocate(1);
            assertEquals(1, incoming.read(1, ordinary, 1));
            assertEquals(8, ordinary.get(0));
            assertEquals(256, loans.bytes());
        } finally {
            first.buf().unref();
        }
        assertEquals(0, loans.bytes());
    }

    @Test void aCompleteLastPieceMovesItsReferenceToTheLoan() throws Exception {
        var storage = new RecvBuffer.Storage(null);
        var incoming = new RecvBuffer();
        var loans = new ReceiveLoans(256, ReceiveLoans.DEFAULT_SLOTS);
        var returns = new AtomicInteger();
        var root = new ReadBuf(ByteBuffer.allocate(256), ignored -> returns.incrementAndGet());
        incoming.insert(storage, 0, root.data(), 0, 1, root);
        root.unref();
        String before = root.trace();
        var chunk = incoming.borrow(0, 1, loans);
        try {
            assertTrue(incoming.isEmpty());
            assertSame(root, chunk.buf(), "the sole root carries the lease without a new owner");
            assertEquals(1, root.refs());
            assertEquals(before, root.trace(), "borrowing the whole piece adds no source ref or unref");
            assertEquals(256, loans.bytes());
        } finally {
            chunk.buf().unref();
        }
        assertEquals(1, returns.get());
        assertEquals(0, loans.bytes());
    }

    @Test void forwardedLeasesChargeOneRootAndPreserveBothSourceAccounts() {
        var first = new ReceiveLoans(256, ReceiveLoans.DEFAULT_SLOTS);
        var second = new ReceiveLoans(256, ReceiveLoans.DEFAULT_SLOTS);
        var destination = new ReceiveLoans(256, ReceiveLoans.DEFAULT_SLOTS);
        var returns = new AtomicInteger();
        var root = new ReadBuf(ByteBuffer.allocate(256), ignored -> returns.incrementAndGet());
        ReadBuf firstSource = java.util.Objects.requireNonNull(first.acquire(root, false));
        ReadBuf secondSource = java.util.Objects.requireNonNull(second.acquire(root, false));
        ReadBuf one = java.util.Objects.requireNonNull(destination.acquire(firstSource, false));
        ReadBuf two = java.util.Objects.requireNonNull(destination.acquire(secondSource, false));
        assertEquals(256, destination.bytes());
        root.unref();
        firstSource.unref();
        secondSource.unref();
        assertEquals(256, first.bytes());
        assertEquals(256, second.bytes());
        one.unref();
        assertEquals(0, first.bytes());
        assertEquals(256, second.bytes());
        assertEquals(256, destination.bytes());
        assertEquals(0, returns.get());
        two.unref();
        assertEquals(0, second.bytes());
        assertEquals(0, destination.bytes());
        assertEquals(1, returns.get());
    }

    @Test void overlappingRangesShareOneStorageReferenceAcrossStreams() throws Exception {
        var storage = new RecvBuffer.Storage(null);
        var loans = new ReceiveLoans(8192, ReceiveLoans.DEFAULT_SLOTS);
        var one = new RecvBuffer();
        var two = new RecvBuffer();
        ByteBuffer data = ByteBuffer.allocate(8192);
        data.put(345, (byte) 7);
        data.put(346, (byte) 8);
        data.put(347, (byte) 9);
        var returns = new AtomicInteger();
        var root = new ReadBuf(data, ignored -> returns.incrementAndGet());
        assertEquals(1, one.insert(storage, 1, data, 346, 1, root));
        assertEquals(2, one.insert(storage, 0, data, 345, 3, root));
        assertEquals(0, one.insert(storage, 0, data, 345, 3, root));
        assertEquals(1, two.insert(storage, 0, data, 345, 1, root));
        assertEquals(2, root.refs());
        assertEquals(0, storage.copied());
        root.unref();

        var chunk = one.borrow(0, 1, loans);
        var alias = two.borrow(0, 1, loans);
        assertSame(chunk.buf().data(), alias.buf().data());
        assertEquals(7, chunk.data().get());
        ByteBuffer out = ByteBuffer.allocate(2);
        assertEquals(2, one.read(1, out, 2));
        assertArrayEquals(new byte[] {8, 9}, out.array());
        assertEquals(0, storage.copied());
        assertEquals(8192, storage.bytes());
        alias.buf().unref();
        assertEquals(0, returns.get());
        chunk.buf().unref();
        assertEquals(1, returns.get());
        assertEquals(0, storage.bytes());
    }

    @Test void budgetFailurePrecedesConsumptionAndNormalReadsStillWork() throws Exception {
        var storage = new RecvBuffer.Storage(null);
        var loans = new ReceiveLoans(256, ReceiveLoans.DEFAULT_SLOTS);
        var incoming = new RecvBuffer();
        for (int i = 0; i < 2; i++) {
            ByteBuffer data = ByteBuffer.allocate(256);
            data.put(0, (byte) (i + 1));
            var root = new ReadBuf(data, null);
            incoming.insert(storage, i, data, 0, 1, root);
            root.unref();
        }
        var first = incoming.borrow(0, 1, loans);
        assertEquals(CoreException.Reason.CHUNK_BUDGET,
                assertThrows(CoreException.class, () -> incoming.borrow(1, 1, loans)).reason());
        ByteBuffer out = ByteBuffer.allocate(1);
        assertEquals(1, incoming.read(1, out, 1));
        assertEquals(2, out.get(0));
        first.buf().unref();
        assertEquals(0, storage.bytes());
    }

}
