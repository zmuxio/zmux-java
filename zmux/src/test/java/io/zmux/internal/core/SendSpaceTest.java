package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.memory.SharedMemory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a session can still send when the budget has no room: only bytes within stream credit, in turn. */
@Timeout(20)
final class SendSpaceTest {
    private static final int BLOCK = SendBacking.BLOCK_BYTES;
    private static final int SPACE = (int) Stream.SMALL_HELD;

    private final MemoryBudget budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
    private final Session session = new Session(CoreConfig.builder().budget(budget).build(), 0);

    @AfterEach void returnsEverything() {
        session.finishClose();
        assertEquals(0, budget.used());
    }

    private Stream stream(long credit) throws CoreException {
        session.streams.peerLimits(0, 100);
        var stream = session.streams.openStream(false);
        session.streams.allocId(stream);
        stream.snd.credit(credit);
        return stream;
    }

    private int write(Stream stream, int bytes) throws CoreException {
        return session.send.write(stream, ByteBuffer.allocate(bytes), false);
    }

    /** Takes n bytes off the front as a carrier and its ACK would. */
    private void sent(Stream stream, int n) {
        long end = stream.snd.sent() + n;
        session.send.dataWritten(stream, end, false);
        session.send.release(stream, end);
    }

    private void exhaust() { budget.limit(budget.used()); }

    private long used() { return budget.used() - budget.limit(); }

    @Test void aWriteStaysWithinCreditEvenInAnOpenBlock() throws Exception {
        var stream = stream(100);
        exhaust();
        assertEquals(100, write(stream, 1000));
        assertEquals(0, room(stream));
        assertEquals(0, write(stream, 1000));
        assertFalse(stream.snd.backing().impossible(stream.snd.backing().minimum(null, 1, 0, 0)), "credit may come");
        stream.snd.credit(150);
        assertEquals(50, room(stream));
        assertEquals(50, write(stream, 1000));
        assertEquals(0, used());
    }

    @Test void theWritePicksThePayerForGood() throws Exception {
        var stream = stream(100);
        long idle = budget.used();
        assertEquals(100, write(stream, 100));
        assertEquals(idle, budget.used(), "within the credit the session pays");
        assertEquals(1000, write(stream, 1000));
        assertEquals(idle + SendBacking.BLOCK_CHARGE, budget.used(), "beyond it the budget, in a block of its own");
        assertEquals(1000, write(stream, 1000));
        assertEquals(idle + SendBacking.BLOCK_CHARGE, budget.used(), "which takes more of them");
        StreamSend.raiseCredit(stream, 1 << 20);
        assertEquals(idle + SendBacking.BLOCK_CHARGE, budget.used(), "credit moves nothing");
        exhaust();
        var other = stream2(1 << 20);
        budget.limit(0);
        assertEquals(3 * BLOCK, write(other, 1 << 20));
        sent(stream, 100);
        assertEquals(BLOCK, write(other, 1 << 20), "the block of the send space returned to it");
        long before = budget.used();
        sent(stream, 2000);
        stream.snd.dropQueue();
        assertEquals(before - SendBacking.BLOCK_CHARGE, budget.used());
        assertEquals(0, write(other, 1), "the block of the budget did not");
    }

    @Test void aViewIsPaidByTheBudgetOrCopied() throws Exception {
        var stream = stream(1 << 20);
        var root = new io.zmux.internal.buffer.ReadBuf(ByteBuffer.allocate(4000), null);
        long idle = budget.used();
        assertEquals(4000, session.send.writeChunk(stream, root.data().duplicate(), root, false));
        assertTrue(budget.used() > idle);
        assertEquals(2, root.refs());
        exhaust();
        var foreign = new io.zmux.internal.buffer.ReadBuf(ByteBuffer.allocate(4000), null);
        assertEquals(4000, session.send.writeChunk(stream, foreign.data().duplicate(), foreign, false));
        assertEquals(1, foreign.refs(), "copied");
        assertEquals(0, used());
        root.unref();
        foreign.unref();
    }

    @Test void aBacklogWithoutCreditLeavesTheSpaceToOthers() throws Exception {
        for (int unread : new int[] {1, 8}) {
            var others = new ArrayList<Stream>();
            budget.limit(SharedMemory.UNLIMITED);
            for (int i = 0; i < unread; i++) {
                others.add(stream(BLOCK / 2));
                assertEquals(3 * BLOCK, write(others.get(i), 3 * BLOCK));
            }
            var stream = stream(1 << 20);
            exhaust();
            for (var other : others) assertEquals(0, write(other, 1));
            for (int i = 0; i < 3; i++) {
                assertEquals(SPACE, write(stream, 1 << 20));
                assertEquals(0, write(stream, 1));
                sent(stream, SPACE);
            }
            for (var other : others) assertEquals(0, write(other, 1));
        }
    }

    @Test void waitersAreServedInOrderWhateverTheirSize() throws Exception {
        var holder = stream(SPACE);
        var streams = List.of(stream(1 << 20), stream(1 << 20), stream(1 << 20));
        var late = stream(1 << 20);
        exhaust();
        assertEquals(SPACE, write(holder, SPACE));
        int[] left = {4 * BLOCK, 1, 2 * BLOCK};
        var served = new ArrayList<Integer>();
        var ready = new ArrayList<Integer>();
        for (int i = 0; i < 3; i++) await(streams.get(i), i, ready);
        // Each returned block goes to the longest waiting writer. A large one goes behind the others for its next block.
        for (int i = 0; i < 7; i++) {
            Stream from = i < 4 ? holder : streams.get(served.get(i - 4));
            sent(from, (int) Math.min(BLOCK, from.unsent()));
            assertEquals(1, ready.size());
            assertEquals(0, write(late, 1), "a newcomer passes no one");
            int next = ready.removeFirst();
            served.add(next);
            left[next] -= write(streams.get(next), left[next]);
            if (left[next] > 0) await(streams.get(next), next, ready);
        }
        assertEquals(List.of(0, 1, 2, 0, 2, 0, 0), served);
        assertEquals(0, used());
    }

    @Test void aLargeMinimumIsNotPassedByWhatWouldFit() throws Exception {
        var holder = stream(SPACE);
        var large = stream(1 << 20);
        var small = stream(1 << 20);
        exhaust();
        assertEquals(SPACE, write(holder, SPACE));
        var ready = new ArrayList<Integer>();
        var backing = large.snd.backing();
        backing.waitForBacking(backing.minimum(null, 3 * BLOCK, 0, 0), () -> ready.add(0));
        await(small, 1, ready);
        for (int i = 0; i < 2; i++) sent(holder, BLOCK);
        assertEquals(List.of(), ready);
        small.snd.backing().cancelWait(null);
        assertEquals(0, write(small, 1), "two blocks are free, but the large write waits for them");
        sent(holder, BLOCK);
        assertEquals(List.of(0), ready);
        assertEquals(3 * BLOCK, write(large, 3 * BLOCK));
        assertEquals(0, used());
    }

    private static void await(Stream stream, int index, List<Integer> ready) {
        var backing = stream.snd.backing();
        backing.waitForBacking(backing.minimum(null, 1, 0, 0), () -> ready.add(index));
    }

    @Test void aWriterWithoutCreditTakesNoTurn() throws Exception {
        var holder = stream(SPACE);
        var blocked = stream(0);
        var next = stream(1);
        exhaust();
        assertEquals(SPACE, write(holder, SPACE));
        var ready = new ArrayList<Integer>();
        await(blocked, 0, ready);
        assertEquals(0, budget.snapshot().waitingConsumers());
        await(next, 1, ready);
        sent(holder, BLOCK);
        assertEquals(List.of(1), ready);
        assertEquals(1, write(next, 1));
        StreamSend.raiseCredit(blocked, 1);
        assertEquals(List.of(1, 0), ready, "credit wakes it");
        assertEquals(0, write(blocked, 2));
        await(blocked, 2, ready);
        sent(holder, BLOCK);
        assertEquals(List.of(1, 0, 2), ready);
        assertEquals(1, write(blocked, 2));
        await(blocked, 3, ready);
        budget.limit(budget.used() + SendBacking.BLOCK_CHARGE);
        assertEquals(List.of(1, 0, 2, 3), ready, "and so does room in the budget");
        assertEquals(1, write(blocked, 1));
        assertEquals(0, used());
    }

    @Test void aStreamResetWhileOthersWaitHandsThemItsBlocks() throws Exception {
        var unread = stream(SPACE);
        var streams = List.of(stream(1 << 20), stream(1 << 20));
        exhaust();
        assertEquals(SPACE, write(unread, SPACE));
        var ready = new ArrayList<Integer>();
        for (int i = 0; i < 2; i++) await(streams.get(i), i, ready);
        session.send.reset(unread, 0);
        session.send.sendTerminal(unread, Stream.SEND_RESET_RECVD); // The peer acknowledges it whatever it reads.
        assertEquals(List.of(0, 1), ready);
        assertEquals(3 * BLOCK, write(streams.get(0), 1 << 20));
        assertEquals(BLOCK, write(streams.get(1), 1 << 20));
        assertTrue(used() <= 0);
    }

    @Test void anObserverHearsOfTheSpaceAndACancelledOfferMovesOn() throws Exception {
        var holder = stream(SPACE);
        var first = stream(1);
        var second = stream(1);
        var watched = stream(1);
        exhaust();
        assertEquals(SPACE, write(holder, SPACE));
        var ready = new ArrayList<Integer>();
        Runnable observer = () -> ready.add(9);
        watched.snd.backing().watch(observer);
        watched.snd.backing().observeCopy(observer);
        await(first, 0, ready);
        await(second, 1, ready);
        sent(holder, BLOCK);
        assertEquals(List.of(0), ready);
        first.snd.backing().cancelWait(null);
        assertEquals(List.of(0, 1), ready);
        second.snd.backing().cancelWait(null);
        assertEquals(List.of(0, 1, 9), ready);
        watched.snd.backing().unwatch(observer);
        assertEquals(0, used());
    }

    @Test void lostCreditMovesWhatItBackedToTheBudget() throws Exception {
        var stream = stream(1);
        exhaust();
        assertEquals(1, write(stream, 1));
        assertEquals(0, used());
        session.conn.receiveAccount().disownSends();
        assertEquals(SendBacking.BLOCK_CHARGE, used());
        assertEquals(SPACE, write(streamOver(1 << 20), 1 << 20));
    }

    private Stream streamOver(long credit) throws CoreException {
        long limit = budget.limit();
        var stream = stream2(credit);
        budget.limit(limit);
        return stream;
    }

    private long room(Stream stream) { return session.send.writable(stream, stream.snd.q().tailRoom()); }

    private Stream stream2(long credit) throws CoreException {
        budget.limit(SharedMemory.UNLIMITED);
        return stream(credit);
    }
}
