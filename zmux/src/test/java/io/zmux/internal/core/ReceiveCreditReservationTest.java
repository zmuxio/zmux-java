package io.zmux.internal.core;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveLoans;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.wire.TransportParams;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ReceiveCreditReservationTest {
    @Test void aPeerStreamPaysForItsSlotAndRepliesFromTheSendSpace() throws Exception {
        for (boolean multipath : new boolean[] {false, true}) {
            var builder = CoreConfig.builder().role(CoreConfig.Role.RESPONDER);
            builder.local().maxStreamsBidi = 1;
            builder.local().maxStreamsUni = 0;
            builder.local().initialMaxData = ConnFlow.MIN_INITIAL_WINDOW;
            if (multipath) builder.local().present |= TransportParams.MULTIPATH;
            long minimum = builder.build().minimumReceiveAdmission();
            assertEquals(ConnFlow.working(multipath) + 2 * ConnFlow.MIN_INITIAL_WINDOW + 3_072 + (multipath ? SendHistory.PAGE_CHARGE : 0), minimum);
            var budget = new MemoryBudget(minimum - 1, null);
            var config = builder.budget(budget).build();
            assertThrows(SharedMemory.Unavailable.class, () -> new Session(config, 0));
            assertEquals(0, budget.used());
            budget.limit(minimum);
            var session = new Session(config, 0);
            try {
                var stream = session.streams().lookup(0, true);
                var reply = session.send.backing(stream);
                assertEquals(minimum, budget.used());
                assertNull(reply.block(), "the peer gave no credit");
                assertEquals(0, reply.writableBytes(0));
                StreamSend.raiseCredit(stream, 1);
                assertEquals(1, reply.writableBytes(0));
                var own = reply.block();
                assertNotNull(own);
                assertEquals(minimum, budget.used());
                own.unref();
                budget.limit(minimum + SendBacking.BLOCK_CHARGE);
                var block = reply.block();
                assertNotNull(block);
                assertEquals(budget.limit(), budget.used());
                block.unref();
            } finally { session.finishClose(); }
            assertEquals(0, budget.used());
        }
    }

    @Test void unusedFeaturesDoNotBuildTheirQueuesOrPerStreamStorage() throws Exception {
        var session = new Session(CoreConfig.builder().build(), 0);
        try {
            var stream = session.streams().openStream(true);
            assertNull(Poke.get(stream.rcv, "buf"));
            assertNull(Poke.get(stream.rcv, "arrived"));
            assertNull(Poke.get(session.datagrams(), "queues"));
            assertNull(Poke.get(session.datagrams(), "feedback"));
            assertFalse(session.datagrams().reportPending());
            assertSame(session.datagrams().feedback(), session.datagrams().feedback());
        } finally { session.finishClose(); }
    }

    @Test void partialHandoffsCannotPinMovableStorageAtTheHardCap() {
        long initial = ConnFlow.MIN_INITIAL_WINDOW;
        long cap = ConnFlow.working(false) + initial * ReceiveLayout.CREDIT_COST + ReceiveLayout.STREAM_CHARGE;
        var budget = new MemoryBudget(cap, null);
        var reservation = ConnFlow.reserveInitial(budget, initial, 0, 0, false, 65535, false);
        assertEquals(1, reservation.reserveStreams(1, ReceiveLayout.STREAM_CHARGE, 0));
        var storage = new RecvBuffer.Storage(reservation);
        var stream = new RecvBuffer();
        var source = new ReadBuf(ByteBuffer.allocate(1).put(0, (byte) 7), null);
        StreamRecv.Chunk pinned = null;
        try {
            for (int offset = 0; offset < 512; offset++) {
                assertEquals(1, stream.insert(storage, offset, source.data(), 0, 1, source));
                var piece = stream.take(offset, 1);
                assertEquals(7, piece.data().get(0));
                if (pinned == null) pinned = piece;
                else {
                    assertNotSame(pinned.buf(), piece.buf());
                    assertEquals(7, pinned.data().get(0));
                    piece.buf().unref();
                }
                assertEquals(1, storage.bytes());
                assertEquals(cap, budget.used());
            }
        } finally {
            source.unref();
            if (pinned != null) pinned.buf().unref();
            stream.clear();
            reservation.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void initialParametersCarryTheWindowTheListenerReserved() throws Exception {
        long granted = ConnFlow.MIN_INITIAL_WINDOW + 64;
        var budget = new MemoryBudget(ConnFlow.working(false) + granted * ConnFlow.RECEIVE_COST, null);
        var builder = CoreConfig.builder().budget(budget);
        builder.local().maxStreamsBidi = 0;
        builder.local().maxStreamsUni = 0;
        var config = builder.build();
        var session = new Session(config, 0);
        try {
            byte[] encoded = session.localParams().toBytes();
            var decoded = TransportParams.decode(ByteBuffer.wrap(encoded), 0, encoded.length);
            assertEquals(granted, decoded.initialMaxData);
            assertEquals(granted, session.conn.advertised());
            assertEquals(budget.limit(), budget.used());
            assertEquals(CoreConfig.DEFAULT_CONNECTION_WINDOW, config.local().initialMaxData);
            assertThrows(SharedMemory.Unavailable.class, () -> new Session(config, 0));
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void bootstrapUsesAllAffordableCredit() {
        var builder = CoreConfig.builder();
        builder.local().maxStreamsBidi = 0;
        builder.local().maxStreamsUni = 0;
        long initial = ConnFlow.MIN_INITIAL_WINDOW;
        long ingress = builder.build().minimumReceiveAdmission();
        var budget = new MemoryBudget(2 * ingress + 64 * ConnFlow.RECEIVE_COST, null).register(0);
        var config = builder.budget(budget).build();
        var first = new Session(config, 0);
        try {
            assertEquals(initial + 64 + ingress / ConnFlow.RECEIVE_COST, first.localParams().initialMaxData);
            assertEquals(budget.limit(), budget.used());
            assertThrows(SharedMemory.Unavailable.class, () -> new Session(config, 0));
        } finally {
            first.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void increasingTheBudgetWakesTheOwnerToPublishNewStreamCredit() throws Exception {
        long batch = StreamTable.batch(256, CoreConfig.DEFAULT_STREAM_WINDOW, true);
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER);
        config.local().initialMaxData = ConnFlow.MIN_INITIAL_WINDOW;
        config.local().maxStreamsBidi = 2 * batch;
        config.local().maxStreamsUni = 0;
        var budget = new MemoryBudget(1L << 30, null).register(0);
        var session = new Session(config.budget(budget).build(), 0);
        var wakes = new AtomicInteger();
        try {
            session.onReceiveRoom(wakes::incrementAndGet);
            assertEquals(batch, session.streams().remoteLimit(0));
            budget.ledger().limit(budget.used());
            session.streams().lookup((batch - 1) << 2, true);
            assertEquals(batch, session.streams().remoteLimit(0));
            wakes.set(0);
            budget.ledger().limit(1L << 30);
            assertEquals(1, wakes.get());
            session.receiveRoom();
            assertEquals(2 * batch, session.streams().remoteLimit(0));
        } finally { session.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void retainedHandleKeepsItsOutcomeAcrossTheFinalAck() throws Exception {
        var ends = CounterSemanticsTest.establishedPair(builder -> builder.local().maxStreamsBidi = 1);
        var peer = ends[0];
        var session = ends[1];
        try {
            var request = peer.streams.openStream(true);
            peer.send.finish(request);
            var batch = new Batch();
            assertTrue(peer.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 0));
            var wire = ByteBuffer.wrap(BatchFixture.flat(batch));
            peer.writeDone(batch, null, 0);
            session.receive(0, 0, new ReadBuf(wire, null), wire, 0, wire.limit(), 0);
            var reply = session.streams.acceptStream(true);
            assertNotNull(reply);
            assertTrue(session.recv.read(reply, ByteBuffer.allocate(1)).fin());
            assertEquals(1, session.send.write(reply, ByteBuffer.allocate(1), true));
            assertTrue(session.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 0));
            session.writeDone(batch, null, 0);
            var retention = session.mp().retention;
            retention.acked(FrameDesc.stream(reply.id, 0, 1, false));
            assertSame(reply, session.streams.get(reply.id));
            assertEquals(1, session.streams.remoteLimit(0));
            assertTrue(reply.datagramsEnded());
            var error = session.send.writeError(reply).streamError();
            session.send.finish(reply);

            retention.acked(FrameDesc.stream(reply.id, 1, 0, true));
            assertNull(session.streams.get(reply.id));
            assertEquals(2, session.streams.remoteLimit(0));
            assertEquals(1, reply.released().bytesAcknowledged());
            assertEquals(error, session.send.writeError(reply).streamError());
            assertTrue(session.recv.read(reply, ByteBuffer.allocate(1)).fin());
            session.send.finish(reply);
            session.streams.release(reply);
            assertEquals(2, session.streams.remoteLimit(0));
        } finally {
            for (var end : ends) end.finishClose();
        }
    }

    private static void acceptAndDrain(Session session, Stream opened) {
        assertSame(opened, session.streams().acceptStream(true));
        Poke.set(opened.rcv, "state", Stream.RECV_DATA_READ);
        session.send.sendTerminal(opened, Stream.SEND_DATA_RECVD);
    }

    @Test void idleStreamCreditStartsSmallGrowsWhenHalfUsedAndReturnsRetiredSlots() throws Exception {
        var builder = CoreConfig.builder().role(CoreConfig.Role.RESPONDER);
        var budget = new MemoryBudget(1L << 30, null).register(0);
        var session = new Session(builder.budget(budget).build(), 0);
        long batch = StreamTable.batch(256, CoreConfig.DEFAULT_STREAM_WINDOW, true);
        long slot = ConnFlow.receiveSlots(1, 0, false);
        long uni = session.localParams().maxStreamsUni;
        long idle = ConnFlow.working(false) + CoreConfig.DEFAULT_CONNECTION_WINDOW * ConnFlow.RECEIVE_COST
                + batch * slot + uni * ReceiveLayout.STREAM_CHARGE;
        try {
            assertEquals(batch, session.streams().remoteLimit(0));
            assertEquals(idle, budget.used());
            var opened = session.streams().lookup(0, true);
            assertEquals(batch, session.streams().remoteLimit(0));
            long half = (batch + 1) / 2;
            session.streams().lookup((half - 1) << 2, true);
            assertEquals(2 * batch, session.streams().remoteLimit(0));
            assertEquals(idle + batch * slot, budget.used());
            acceptAndDrain(session, opened);
            assertEquals(2 * batch, session.streams().remoteLimit(0), "an issued cumulative limit cannot be withdrawn");
            assertEquals(idle + (batch - 1) * slot, budget.used());
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void standaloneAndListenerPrepayTheSameFirstBatch() throws Exception {
        var budget = new MemoryBudget(1L << 30, null);
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).stagedUni(false).budget(budget);
        config.local().maxStreamsBidi = 64;
        config.local().maxStreamsUni = 64;
        var session = new Session(config.build(), 0);
        long slot = ConnFlow.receiveSlots(1, 0, false);
        long idle = budget.used();
        try {
            long batch = 64;
            assertEquals(batch, session.localParams().maxStreamsBidi);
            assertEquals(batch, session.localParams().maxStreamsUni);
            assertEquals(ConnFlow.working(false) + session.localParams().initialMaxData * ConnFlow.RECEIVE_COST
                    + batch * (slot + ReceiveLayout.STREAM_CHARGE), idle);
            assertTrue(session.raiseIncomingStreams(128, 128));
            assertEquals(128, session.streams().remoteLimit(0));
            assertEquals(idle + (128 - batch) * (slot + ReceiveLayout.STREAM_CHARGE), budget.used());
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void aRaisedStreamLimitSurvivesDrainingWithoutABudget() throws Exception {
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER);
        config.local().maxStreamsBidi = 8;
        var session = new Session(config.build(), 0);
        try {
            assertTrue(session.raiseIncomingStreams(64, 0));
            assertEquals(64, session.streams().remoteLimit(0));
            for (long i = 0; i < 16; i++) {
                var opened = session.streams().lookup(i << 2, true);
                acceptAndDrain(session, opened);
                assertEquals(65 + i, session.streams().remoteLimit(0));
            }
        } finally {
            session.finishClose();
        }
    }

    @Test void aStreamRaiseReservesBothTypesOrChangesNeither() throws Exception {
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).stagedUni(false);
        config.local().maxStreamsBidi = 4;
        config.local().maxStreamsUni = 4;
        var budget = new MemoryBudget(1L << 30, null).register(0);
        var session = new Session(config.budget(budget).build(), 0);
        long bidiSlot = ConnFlow.receiveSlots(1, 0, false);
        long uniSlot = ReceiveLayout.STREAM_CHARGE;
        long idle = budget.used();
        try {
            budget.ledger().limit(idle + 4 * bidiSlot + 4 * uniSlot - 1);
            assertFalse(session.raiseIncomingStreams(8, 8));
            assertEquals(4, session.streams().remoteLimit(0));
            assertEquals(4, session.streams().remoteLimit(1));
            assertEquals(idle, budget.used());
            budget.ledger().limit(idle + 4 * bidiSlot + 4 * uniSlot);
            assertTrue(session.raiseIncomingStreams(8, 8));
            assertEquals(8, session.streams().remoteLimit(0));
            assertEquals(8, session.streams().remoteLimit(1));
            long raised = idle + 4 * bidiSlot + 4 * uniSlot;
            assertEquals(raised, budget.used());
            var opened = session.streams().lookup(0, true);
            acceptAndDrain(session, opened);
            assertEquals(9, session.streams().remoteLimit(0));
            assertEquals(raised, budget.used(), "a raised limit keeps its slots as streams drain");
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void unlimitedUsesTheSamePrepaidStorageAsFinite() {
        var ledger = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var account = ConnFlow.reserveInitial(ledger, ConnFlow.MIN_INITIAL_WINDOW, 0, 0, false, 65535, false);
        long initial = ledger.used();
        long receive = initial - SendBacking.SPACE;
        assertFalse(account.tryRetainReceive(receive + 1));
        assertTrue(account.tryRetainReceive(receive));
        ledger.limit(initial);
        assertFalse(account.tryRetainReceive(1));
        account.close();
        assertEquals(receive, ledger.used());
        account.releaseRetainedReceive(receive);
        assertEquals(0, ledger.used());
    }

    @Test void unusedSlotsRemainChargedAcrossLiveLimitChanges() throws Exception {
        var ledger = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).stagedUni(false).budget(ledger);
        long max = io.zmux.internal.wire.VarInt.MAX_STREAM_COUNT;
        config.local().maxStreamsBidi = config.local().maxStreamsUni = max;
        var session = new Session(config.build(), 0);
        try {
            assertEquals(128, session.localParams().maxStreamsBidi);
            assertEquals(256, session.localParams().maxStreamsUni);
            long committed = ledger.used();
            ledger.limit(committed - 1);
            assertEquals(committed, ledger.used(), "issued slots stay");
            assertFalse(ledger.tryCharge(1));
            ledger.limit(committed);
            assertNotNull(session.streams().lookup(0, true));
            assertEquals(committed, ledger.used());
            assertFalse(session.raiseIncomingStreams(0, max - 1) && session.streams().remoteLimit(1) > 256);
        } finally { session.finishClose(); }
        assertEquals(0, ledger.used());
    }

    @Test void retiringWideSlotBatchesReturnsTheExactOrdinaryBalance() {
        var ledger = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var account = ConnFlow.reserveInitial(ledger, 16384, 1, 1, false, 65535, false);
        long slot = ConnFlow.receiveSlots(1, 0, false);
        long initial = ledger.used();
        long max = io.zmux.internal.wire.VarInt.MAX_STREAM_COUNT;
        assertTrue(account.raiseSlots(max - 1, slot, 0, 0));
        assertTrue(ledger.snapshot().overflow());
        account.releaseStreams(max - 2, slot, 0);
        assertEquals(initial + slot, ledger.used());
        assertEquals(slot * 2 + ReceiveLayout.STREAM_CHARGE, ledger.snapshot().metadataReserve());
        account.releaseStreams(1, slot, 0);
        ledger.limit(initial);
        account.close();
        assertEquals(0, ledger.used());
        assertEquals(0, ledger.snapshot().metadataReserve());
    }

    @Test void explicitRaiseCanExceedThePublicByteRange() {
        var ledger = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var config = CoreConfig.builder().stagedUni(false).budget(ledger);
        long max = io.zmux.internal.wire.VarInt.MAX_STREAM_COUNT;
        var session = new Session(config.build(), 0);
        try {
            assertTrue(session.raiseIncomingStreams(max, max));
            assertEquals(max, session.streams().remoteLimit(0));
            assertEquals(max, session.streams().remoteLimit(1));
            assertEquals(Long.MAX_VALUE, ledger.used());
            ledger.limit(Long.MAX_VALUE - 1);
            assertTrue(ledger.pressure());
            assertFalse(ledger.tryCharge(1), "a total beyond the counter leaves nothing free");
        } finally { session.finishClose(); }
        assertEquals(0, ledger.used());
    }

    @Test void aStagedUniRaiseReservesItsSlotsBeforeTheFirstAccept() throws Exception {
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER);
        config.local().initialMaxData = ConnFlow.MIN_INITIAL_WINDOW;
        config.local().maxStreamsBidi = 0;
        long initial = config.local().maxStreamsUni;
        long slot = ReceiveLayout.STREAM_CHARGE;
        long ingress = config.build().minimumReceiveAdmission() + (initial - 1) * slot;
        long raise = 300;
        var budget = new MemoryBudget(ingress + (raise - initial) * slot - 1, null).register(0);
        var session = new Session(config.budget(budget).build(), 0);
        try {
            long idle = budget.used();
            assertFalse(session.raiseIncomingStreams(0, raise));
            assertEquals(idle, budget.used());
            budget.ledger().limit(budget.limit() + 1);
            assertTrue(session.raiseIncomingStreams(0, raise));
            assertEquals(initial, session.streams().remoteLimit(1), "staged credit waits for the first accept");
            assertEquals(idle + (raise - initial) * slot, budget.used());
            assertNull(session.streams().acceptStream(false));
            assertEquals(raise, session.streams().remoteLimit(1));
            assertEquals(idle + (raise - initial) * slot, budget.used());
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void stagedUniAcceptPublishesOnlyTheSlotsItCanFundAndRetriesOnRelease() throws Exception {
        var config = CoreConfig.builder().role(CoreConfig.Role.RESPONDER);
        config.local().initialMaxData = ConnFlow.MIN_INITIAL_WINDOW;
        config.local().maxStreamsBidi = 0;
        long initial = config.local().maxStreamsUni;
        long target = 32;
        config.uniTarget(target);
        long slot = ReceiveLayout.STREAM_CHARGE;
        long ingress = config.build().minimumReceiveAdmission() + (initial - 1) * slot;
        long held = (target - initial - 1) * slot;
        var budget = new MemoryBudget(ingress + held + slot, null).register(0);
        assertTrue(budget.tryCharge(held));
        var session = new Session(config.budget(budget).build(), 0);
        var wakes = new AtomicInteger();
        try {
            session.onReceiveRoom(wakes::incrementAndGet);
            assertEquals(initial, session.localParams().maxStreamsUni);
            assertFalse(session.ctl.maxStreams(1));
            assertNull(session.streams().acceptStream(false));
            assertEquals(initial + 1, session.streams().remoteLimit(1));
            assertEquals(ingress + held + slot, budget.used());
            assertTrue(session.ctl.maxStreams(1));
            assertEquals(0, wakes.get());
            budget.release(held);
            assertEquals(1, wakes.get());
            session.receiveRoom();
            assertEquals(target, session.streams().remoteLimit(1));
            assertEquals(ingress + (target - initial) * slot, budget.used());
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void growthLimitUsesPhysicalBytesAndTheLiveBudgetWithoutRevokingCredit() {
        var budget = new MemoryBudget(1000, null).register(0);
        var account = budget.reserveReceive(new io.zmux.internal.memory.SharedMemory.Admission(25, 25, 4, 0, 0, 0, 0, 1, 1, 16, io.zmux.internal.memory.SharedMemory.SendSpace.NONE), false);
        assertNotNull(account);
        var wakes = new AtomicInteger();
        account.onRoom(wakes::incrementAndGet);
        try {
            assertEquals(87, account.renew(25, 250, Long.MAX_VALUE, 0));
            assertEquals(348, budget.used(), "the quarter-budget grant is rounded down to whole positions");
            assertEquals(0, wakes.get(), "a cap-limited account waits for a change in its allowance");

            budget.growth(100);
            assertEquals(87, account.renew(87, 250, Long.MAX_VALUE, 0), "existing wire credit stays backed");
            assertEquals(40, account.renew(40, 40, Long.MAX_VALUE, 0));
            assertEquals(50, account.renew(40, 250, Long.MAX_VALUE, 0), "growth still uses the bootstrap reservation as its base");
            budget.ledger().limit(199);
            assertEquals(200, budget.used());
            assertEquals(50, account.renew(50, 250, Long.MAX_VALUE, 0), "issued credit survives a limit below it");
            budget.ledger().limit(1000);
            assertEquals(50, account.windowAllowance(), "the growth cap stays in force");

            budget.growth(200);
            assertEquals(1, wakes.get());
            assertEquals(75, account.renew(50, 250, Long.MAX_VALUE, 0));
            budget.growth(Long.MIN_VALUE);
            assertEquals(2, wakes.get());
            assertEquals(250, account.renew(75, 250, Long.MAX_VALUE, 0), "negative removes the growth cap");

            budget.ledger().limit(1200);
            budget.growth(0);
            assertEquals(25, account.renew(25, 25, Long.MAX_VALUE, 0));
            assertEquals(100, account.renew(25, 250, Long.MAX_VALUE, 0), "the default follows the current budget");
        } finally {
            account.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void theDefaultGrowthLimitIsUnlimitedWithAnUnlimitedBudget() {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null).register(0);
        var account = budget.reserveReceive(new io.zmux.internal.memory.SharedMemory.Admission(25, 25, 4, 0, 0, 0, 0, 1, 1, 16, io.zmux.internal.memory.SharedMemory.SendSpace.NONE), false);
        assertNotNull(account);
        try {
            assertEquals(4096, account.renew(25, 4096, Long.MAX_VALUE, 0));
            budget.growth(100);
            assertEquals(25, account.renew(25, 25, Long.MAX_VALUE, 0));
            assertEquals(50, account.renew(25, 4096, Long.MAX_VALUE, 0), "an explicit positive cap still applies");
        } finally {
            account.close();
        }
    }

    @Test void pressureFreezesAllOptionalWindowGrowth() {
        var budget = new MemoryBudget(1000, null).register(-1);
        var larger = budget.reserveReceive(new io.zmux.internal.memory.SharedMemory.Admission(400, 400, 1, 0, 0, 0, 0, 1, 1, 16, io.zmux.internal.memory.SharedMemory.SendSpace.NONE), false);
        var smaller = budget.reserveReceive(new io.zmux.internal.memory.SharedMemory.Admission(250, 250, 1, 0, 0, 0, 0, 1, 1, 16, io.zmux.internal.memory.SharedMemory.SendSpace.NONE), false);
        assertNotNull(larger);
        assertNotNull(smaller);
        try {
            assertTrue(budget.tryCharge(350));
            budget.release(150);
            assertTrue(budget.pressure());
            assertEquals(400, larger.growWindow(450));
            assertEquals(250, smaller.growWindow(400));
            budget.release(200);
            assertFalse(budget.pressure());
            assertEquals(450, larger.growWindow(450));
        } finally {
            larger.close();
            smaller.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void listenerPressureReturnsWindowBackingOnlyAfterAdvertisedPositionsRetire() {
        var builder = CoreConfig.builder();
        long initial = ConnFlow.MIN_INITIAL_WINDOW;
        builder.local().initialMaxData = initial;
        builder.local().maxStreamsBidi = 0;
        builder.local().maxStreamsUni = 0;
        long ingress = builder.build().minimumReceiveAdmission();
        var budget = new MemoryBudget(8 * ingress, null).register(0);
        var session = new Session(builder.budget(budget).build(), 0);
        try {
            long grown = initial + 4096;
            session.conn.grow(grown);
            assertEquals(grown, session.conn.maxDataValue());
            session.conn.maxDataSent(grown, new RecordWriter());
            long committed = budget.used();
            budget.ledger().limit(committed);
            session.setNow(0);
            assertEquals(grown, session.conn.window());
            assertEquals(grown, session.conn.advertised());
            assertEquals(committed, budget.used());

            assertTrue(session.conn.received(4096));
            session.conn.releaseUnbuffered(4096);
            session.conn.retire(4096, 0);
            assertEquals(initial, session.conn.window());
            assertEquals(grown, session.conn.advertised());
            assertEquals(ingress, budget.used());
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void aBlockedAccountWakesOnTheExactRefundAndCanCancelItsOwnWait() {
        long receive = ConnFlow.working(false) + ConnFlow.MIN_INITIAL_WINDOW * ConnFlow.RECEIVE_COST;
        long limit = 2 * receive + (2L << 20);
        var budget = new MemoryBudget(limit, null);
        var first = ConnFlow.reserveInitial(budget, ConnFlow.MIN_INITIAL_WINDOW, 0, 0, false, 65535, false);
        var second = ConnFlow.reserveInitial(budget, ConnFlow.MIN_INITIAL_WINDOW, 0, 0, false, 65535, false);
        long block = SendBacking.BLOCK_CHARGE;
        assertTrue(first.reserveView(block));
        long otherPressure = limit - budget.used();
        assertTrue(budget.tryCharge(otherPressure));
        assertEquals(limit, budget.used());

        var calls = new AtomicInteger();
        Object key = new Object();
        second.register(key, block, block, 0, false, calls::incrementAndGet);
        assertEquals(0, calls.get());
        first.releaseView(block);
        assertEquals(1, calls.get());
        assertTrue(second.claim(key, block, io.zmux.internal.memory.SharedMemory.Receive.Use.VIEW));
        assertEquals(block, second.reservedBytes() - receive);
        assertTrue(budget.tryCharge(limit - budget.used()));
        second.register(key, block, block, 0, false, calls::incrementAndGet);
        second.withdraw(key);
        second.releaseView(block);
        assertEquals(1, calls.get());
        first.close();
        second.close();
        budget.release(otherPressure);
        assertEquals(0, budget.used());
    }

    @Test void cancelledGrantDoesNotReappearOnALimitIncrease() {
        var budget = new MemoryBudget(1 << 20, null);
        var account = ConnFlow.reserveInitial(budget, 16384, 0, 0, false, 65535, false);
        var calls = new AtomicInteger();
        Object key = new Object();
        assertTrue(budget.tryCharge(1024));
        long need = budget.limit() - budget.used() + 1;
        account.register(key, need, need, 0, false, calls::incrementAndGet);
        account.withdraw(key);
        budget.release(1024);
        budget.limit(4L << 20);
        assertEquals(0, calls.get());
        account.close();
    }

    @Test void consumptionClearsUnfundedGrowthWithoutHostPressure() {
        long initial = ConnFlow.MIN_INITIAL_WINDOW;
        long total = ConnFlow.working(false) + initial * ConnFlow.RECEIVE_COST;
        var budget = new MemoryBudget(total + 1, null);
        var account = ConnFlow.reserveInitial(budget, initial, 0, 0, false, 65535, false);
        var calls = new AtomicInteger();
        account.onRoom(calls::incrementAndGet);
        var conn = new ConnFlow(initial, () -> {}, account, false, () -> {});
        assertTrue(conn.received(1));
        conn.bufferCap(initial);
        conn.buffer(1);
        assertFalse(conn.underPressure());
        assertEquals(initial, conn.maxDataValue());
        conn.retire(1, 1);
        assertEquals(initial + 1, conn.maxDataValue());
        budget.limit(1 << 20);
        assertEquals(0, calls.get());
        conn.releaseReservation();
    }

    @Test void loweringTheBudgetKeepsExactlyLiveViews() {
        long receive = ConnFlow.working(false) + ConnFlow.MIN_INITIAL_WINDOW * ConnFlow.RECEIVE_COST;
        var budget = new MemoryBudget(4L << 20, null);
        var session = ConnFlow.reserveInitial(budget, ConnFlow.MIN_INITIAL_WINDOW, 0, 0, false, 65535, false);
        long live = SendBacking.BLOCK_CHARGE;
        assertTrue(session.reserveView(live));
        assertEquals(receive + live, budget.used());
        budget.ledger().limit(receive + live - 1);
        assertEquals(receive + live, budget.used());
        assertFalse(session.reserveView(1));
        session.releaseView(live);
        assertEquals(receive, budget.used());
        session.close();
        assertEquals(0, budget.used());
    }

    @Test void growthReservesBeforeChangingCreditAndKeepsOpenHolesCommitted() {
        long initial = ConnFlow.MIN_INITIAL_WINDOW;
        // Window growth leaves one local direction's funding unused.
        long keep = 2L * io.zmux.internal.buffer.ReceiveSizes.MAX_BLOCK;
        long turn = (initial - 4) * ConnFlow.RECEIVE_COST;
        var budget = new MemoryBudget(ConnFlow.working(false) + (initial + 64) * ConnFlow.RECEIVE_COST + keep + turn + 1, null);
        var reservation = ConnFlow.reserveInitial(budget, initial, 0, 0, false, 65535, false);
        reservation.keepFree(keep);
        var conn = new ConnFlow(initial, () -> {}, reservation, false, () -> {});
        assertTrue(conn.received(initial)); // The peer can fill all but the four arrived bytes later.
        conn.bufferCap(initial);
        conn.buffer(4);
        conn.grow(conn.windowAllowance());
        assertEquals(initial + 60, conn.window());
        assertEquals(budget.limit() - keep - turn - 1, budget.used());
        assertEquals(initial + 64, conn.maxDataValue());
        long committed = budget.used();
        budget.ledger().limit(committed - 1);
        assertEquals(committed, budget.used());
        assertEquals(initial + 64, conn.maxDataValue());
        conn.releaseReservation();
        assertEquals(0, budget.used());
    }

    @Test void aPartialMaxDataGrantIsRetriedAfterReleaseEvenBelowTheUpdateThreshold() {
        long initial = ConnFlow.MIN_INITIAL_WINDOW;
        long cost = ConnFlow.RECEIVE_COST;
        long ingress = ConnFlow.working(false) + initial * cost;
        long keep = ReceiveLayout.STREAM_CHARGE + SendBacking.PREAMBLE_CHARGE;
        var budget = new MemoryBudget(ingress + keep + 8 * cost, null).register(-1);
        var account = ConnFlow.reserveInitial(budget, initial, 0, 0, false, 65535, false);
        assertTrue(budget.tryCharge(4 * cost));
        var updates = new AtomicInteger();
        var conn = new ConnFlow(initial, updates::incrementAndGet, account, false, () -> {});
        conn.onRoom(conn::receiveCreditRoom);
        try {
            assertTrue(conn.received(128));
            conn.releaseUnbuffered(128);
            conn.onDataBlocked(initial);
            assertEquals(1, updates.get());
            long partial = conn.maxDataValue();
            assertEquals(initial + 4, partial);
            conn.maxDataSent(partial, new RecordWriter());
            assertEquals(1, updates.get());

            budget.release(4 * cost);
            assertEquals(2, updates.get());
            assertEquals(initial + 8, conn.maxDataValue());
        } finally {
            conn.releaseReservation();
        }
        assertEquals(0, budget.used());
    }

    @Test void closingTheReservationKeepsAnOutstandingLoanCharged() throws Exception {
        long credit = ConnFlow.MIN_INITIAL_WINDOW;
        var budget = new MemoryBudget(ConnFlow.working(false) + credit * ConnFlow.RECEIVE_COST, null);
        var reservation = ConnFlow.reserveInitial(budget, credit, 0, 0, false, 65535, false);
        var storage = new RecvBuffer.Storage(reservation);
        var received = new RecvBuffer();
        var data = ByteBuffer.allocate(4096);
        var root = new ReadBuf(data, null);
        try { received.insert(storage, 0, data, 0, 1, root); } finally { root.unref(); }
        var loan = received.borrow(0, 1, new ReceiveLoans(data.capacity(), 1, reservation));
        try {
            received.clear();
            reservation.close();
            assertEquals(1, loan.buf().capacity());
            long charge = loan.buf().capacity() + ReceiveLoans.DESCRIPTOR;
            assertEquals(charge, budget.used());
            budget.ledger().limit(charge - 1);
            assertEquals(charge, budget.used());
        } finally {
            loan.buf().unref();
        }
        assertEquals(0, budget.used());
    }
}
