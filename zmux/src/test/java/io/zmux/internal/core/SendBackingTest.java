package io.zmux.internal.core;

import io.zmux.internal.loop.ChunkAccess;
import io.zmux.internal.spi.ProviderBackings;
import io.zmux.internal.memory.SharedMemory;

import io.zmux.internal.memory.MemoryBudget;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class SendBackingTest {
    private static Session session(MemoryBudget budget) {
        var config = CoreConfig.builder().budget(budget);
        config.local().initialMaxData = ConnFlow.MIN_INITIAL_WINDOW;
        config.local().maxStreamsBidi = config.local().maxStreamsUni = 0;
        return new Session(config.build(), 0);
    }

    private static final long LOCAL_UNI = ReceiveLayout.STREAM_CHARGE + SendBacking.PREAMBLE_CHARGE;
    private static final long NO_STREAMS = ConnFlow.working(false) + ConnFlow.MIN_INITIAL_WINDOW * ConnFlow.RECEIVE_COST;

    @Test void twoDirectionsRaceForOneOptionalBlockAndReturnTheirGrants() throws Exception {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var session = session(budget);
        try (var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var left = session.streams.openStream(false);
            var right = session.streams.openStream(false);
            long base = budget.used();
            budget.limit(base + SendBacking.BLOCK_CHARGE);
            int max = 2 * SendBacking.BLOCK_BYTES;
            var start = new java.util.concurrent.CyclicBarrier(2);
            var a = workers.submit(() -> {
                start.await(10, java.util.concurrent.TimeUnit.SECONDS);
                return session.send.reservePrefix(left, max, 1, 0, null);
            });
            var b = workers.submit(() -> {
                start.await(10, java.util.concurrent.TimeUnit.SECONDS);
                return session.send.reservePrefix(right, max, 1, 0, null);
            });
            int x = a.get(10, java.util.concurrent.TimeUnit.SECONDS);
            int y = b.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(SendBacking.BLOCK_BYTES, x + y, "without credit only the budget's block is there");
            assertEquals(x + y, session.conn.sendHeld());
            assertEquals(x + y, session.conn.receiveAccount().snapshot().reservedUncommitted());
            assertEquals(0, left.demand() + right.demand());
            assertEquals(budget.limit(), budget.used());
            session.send.settle(left, 0, x, false);
            session.send.settle(right, 0, y, false);
            assertEquals(0, session.conn.sendHeld());
            assertEquals(0, session.conn.receiveAccount().snapshot().reservedUncommitted());
            assertEquals(base, budget.used());
        } finally { session.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void directSlicesOnTwoStreamsChargeOneAllocationUntilLastRelease() throws Exception {
        var budget = new MemoryBudget(Long.MAX_VALUE, null);
        var config = CoreConfig.builder().budget(budget).build();
        var session = new Session(config, 0);
        var provider = new ProviderBackings();
        var root = ByteBuffer.allocateDirect(8192);
        var first = ChunkAccess.take(provider.chunk(root, root.capacity(), root.slice(0, 1), () -> {}, () -> {}));
        var second = ChunkAccess.take(provider.chunk(root, root.capacity(), root.slice(1, 1), () -> {}, () -> {}));
        try {
            var a = session.sending().backing(session.streams().openStream(true));
            var b = session.sending().backing(session.streams().openStream(true));
            long base = budget.used();
            budget.limit(base + root.capacity() - 1);
            assertFalse(a.reserveSlice(first.buf()));
            budget.limit(Long.MAX_VALUE);
            assertTrue(a.reserveSlice(first.buf()));
            assertTrue(b.reserveSlice(second.buf()));
            a.releaseSlice();
            b.releaseSlice();
            assertEquals(base + root.capacity(), budget.used());
            first.buf().unref();
            assertEquals(base + root.capacity(), budget.used());
            second.buf().unref();
            assertEquals(base, budget.used());
        } finally { session.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void tighteningLimitPreservesPrepaidFirstPreamble() throws Exception {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
        Session[] pair = CounterSemanticsTest.establishedPair(c -> {
            c.budget(budget);
            c.local().present |= io.zmux.internal.wire.TransportParams.PREAMBLE;
        });
        var s = pair[0];
        try {
            s.onReceiveRoom(s::receiveRoom);
            Stream st = s.streams.openStream(true);
            long candidate = s.streams.candidateId(st);
            budget.limit(budget.used());
            assertEquals(candidate, s.streams.pinId(st));
            assertTrue(st.snd.preLen() > 0);
        } finally {
            for (var session : pair) session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void firstWriteAfterPreambleRetirementKeepsOffsetAndBacking() throws Exception {
        var pair = CounterSemanticsTest.establishedPair(c ->
                c.local().present |= io.zmux.internal.wire.TransportParams.PREAMBLE);
        var sender = pair[0];
        try {
            var stream = sender.streams.openStream(true);
            sender.streams.pinId(stream);
            var part = stream.snd;
            var backing = part.backing();
            long offset = part.preLen();
            assertTrue(offset > 0);
            var batch = new Batch();
            assertTrue(sender.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, sender.now()));
            sender.writeDone(batch, null, sender.now());
            assertEquals(offset, part.sent());
            sender.send.release(stream, offset);
            assertEquals(offset, part.queueBase());
            assertEquals(offset, part.queueEnd());
            assertEquals(1, sender.send.write(stream, ByteBuffer.wrap(new byte[]{42}), false));
            assertSame(backing, part.q().backing());
            assertEquals(offset + 1, part.queueEnd());
            assertEquals(42, part.q().peek(offset, 1).data().get());
        } finally {
            for (var session : pair) session.finishClose();
        }
    }

    @Test void forwardCursorSurvivesReinjectionAndPartialPrefixRelease() {
        var q = new SendQueue();
        int block = SendBacking.BLOCK_BYTES;
        byte[] payload = new byte[4 * block];
        for (int i = 0; i < payload.length; i++) payload[i] = (byte) (i / block + 1);
        assertEquals(payload.length, q.write(ByteBuffer.wrap(payload)));
        try {
            assertEquals(3, q.peek(2L * block, 1).data().get());
            q.prepend(new byte[]{7});
            assertEquals(2, q.peek(2L * block, 1).data().get());
            assertEquals(4, q.peek(3L * block + 1, 1).data().get());
            assertEquals(7, q.peek(0, 1).data().get());
            q.release(3L * block + 5);
            assertEquals(block - 4, q.peek(q.base(), block).data().remaining());
            q.release(q.end());
            assertNull(q.peek(q.end(), 1));
        } finally { q.drop(); }
    }

    @Test void tightAdmittedDirectionsEachWriteAndRejectTheNextBeforeAllocating() throws Exception {
        var budget = new MemoryBudget(NO_STREAMS + 2 * LOCAL_UNI, null);
        var session = session(budget);
        try {
            var first = session.streams.openStream(false);
            var second = session.streams.openStream(false);
            assertEquals(CoreException.Reason.MEMORY_BUDGET,
                    assertThrows(CoreException.class, () -> session.streams.openStream(false)).reason());
            assertEquals(2, session.streams.count());
            assertEquals(budget.limit(), budget.used());
            for (Stream stream : new Stream[] {first, second}) {
                int half = (int) Stream.SMALL_HELD / 2;
                assertEquals(0, session.send.write(stream, ByteBuffer.allocate(half), false));
                stream.snd.credit(half);
                assertEquals(half, session.send.write(stream, ByteBuffer.allocate(2 * half), false));
                assertEquals(budget.limit(), budget.used());
            }
        } finally { session.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void theEntireReceiveCommitmentAndTheSendSpaceCanBeInUseTogether() throws Exception {
        long rx = NO_STREAMS - SendBacking.SPACE;
        var budget = new MemoryBudget(NO_STREAMS + LOCAL_UNI, null);
        var session = session(budget);
        var receive = session.conn.receiveAccount();
        var out = session.streams.openStream(false);
        assertTrue(receive.tryRetainReceive(rx));
        try {
            assertFalse(receive.tryRetainReceive(1), "the send space is outside the receive commitment");
            out.snd.credit(Stream.SMALL_HELD);
            assertTrue(out.snd.q().backing().blockReady());
            var data = ByteBuffer.allocate((int) Stream.SMALL_HELD);
            assertEquals(Stream.SMALL_HELD, session.send.write(out, data, false));
            assertEquals(budget.limit(), budget.used());
        } finally {
            receive.releaseRetainedReceive(rx);
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void aSendSpaceBlockStaysTakenWhileTheLastBatchPinsIt() throws Exception {
        var budget = new MemoryBudget(NO_STREAMS + LOCAL_UNI, null);
        var session = session(budget);
        var stream = session.streams.openStream(false);
        stream.snd.credit(Stream.SMALL_HELD);
        assertEquals(Stream.SMALL_HELD, session.send.write(stream, ByteBuffer.allocate((int) Stream.SMALL_HELD), false));
        Pin outstanding = stream.snd.q().peek(0, 1).pin();
        outstanding.ref();
        try {
            session.send.cancelUnopened(stream);
            assertEquals(NO_STREAMS, budget.used());
            var next = session.streams.openStream(false);
            next.snd.credit(Stream.SMALL_HELD);
            var data = ByteBuffer.allocate((int) Stream.SMALL_HELD);
            assertEquals(3 * SendBacking.BLOCK_BYTES, session.send.write(next, data, false));
            assertEquals(0, session.send.write(next, data, false));
            outstanding.unref();
            assertEquals(SendBacking.BLOCK_BYTES, session.send.write(next, data, false));
        } finally {
            session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void unresolvedWriteWakesForAnotherAccountsBackingRelease() throws Exception {
        long cap = NO_STREAMS + LOCAL_UNI + SendBacking.BLOCK_CHARGE;
        var budget = new MemoryBudget(cap, null);
        assertTrue(budget.tryCharge(SendBacking.BLOCK_CHARGE));
        var session = session(budget);
        session.onReceiveRoom(session::receiveRoom);
        try {
            var st = session.streams.openStream(false);
            var data = ByteBuffer.allocate(8 * SendBacking.BLOCK_BYTES);
            st.snd.credit(4 * SendBacking.BLOCK_BYTES);
            assertEquals(4 * SendBacking.BLOCK_BYTES, session.send.write(st, data, false));
            assertEquals(0, session.send.write(st, data, false));
            var wakes = new AtomicInteger();
            session.send.waitWrite(st, new Waiter() {
                @Override public void wake() { wakes.incrementAndGet(); }
            }, data.remaining());
            budget.release(SendBacking.BLOCK_CHARGE);
            var ready = new java.util.ArrayList<Waiter>();
            session.outbox().takeWakes(ready);
            ready.forEach(Waiter::wake);
            assertEquals(1, wakes.get());
            assertEquals(SendBacking.BLOCK_BYTES, session.send.write(st, data, false));
            assertEquals(cap, budget.used());
        } finally { session.finishClose(); }
        assertEquals(0, budget.used());
    }
}
