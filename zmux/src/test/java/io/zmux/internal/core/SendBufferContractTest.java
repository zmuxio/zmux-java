package io.zmux.internal.core;

import io.zmux.internal.memory.MemoryBudget;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

class SendBufferContractTest {
    private static Session highBDP() {
        return highBDP(CoreConfig.builder());
    }

    private static Session highBDP(CoreConfig.Builder b) {
        Session s = PipeTargetTest.session(b);
        Pipe p = s.pipes.get(0);
        Poke.set(p.mp().rtt(), "smoothed", Time.SECOND);
        Poke.set(p.out().snd.re(), "blockedNow", true);
        p.out().snd.re().sample(512L << 20, false, 0, false, 0);
        Poke.set(p.out().snd.re(), "blockedNow", false);
        return s;
    }
    @Test void heldBytesAboveBothSessionAndSmallAllowanceLeaveNoRoom() {
        var ledger = PipeTargetTest.session().conn;
        var direction = new Stream(true, true).snd;
        long allowance = MemoryBudget.SendLedger.SMALL;
        ledger.refresh(direction, allowance + 1, allowance + 1, false, 0, false);
        assertEquals(0, ledger.quote(direction, allowance, null, 0));
        assertEquals(1, ledger.quote(direction, allowance + 2, null, 0));
    }

    @Test void bdpNeverInflatesUnsentRoom() {
        var budget = new MemoryBudget(256L << 20, null);
        Session s = highBDP(CoreConfig.builder().budget(budget));
        long flight = s.mp().retention.retransmitBudget();
        assertTrue(flight > budget.limit());
        assertEquals(s.cfg.sendBuffer(), s.send.sendRoom(new Stream(true, true)));
        budget.limit(budget.used());
        assertEquals(flight, s.mp().retention.retainRoom());
    }

    @Test void handoffAtFullBudgetTransfersBackingAndReopensTheQueue() throws Exception {
        var budget = new MemoryBudget(24L << 20, null);
        Session s = CounterSemanticsTest.established(b -> b.budget(budget).sendBuffer(65536));
        Stream st = s.streams().openStream(true);
        assertEquals(65536, s.send.write(st, java.nio.ByteBuffer.allocate(65536), false));
        budget.limit(budget.used());
        long before = s.mp().retention.retainRoom();
        assertTrue(before > 65536);
        assertEquals(0, s.send.sendRoom(st));
        s.mp().retention.retain(s.send.dataWritten(st, 65536, false));
        assertEquals(65536, s.send.sendRoom(st));
        assertEquals(0, s.conn.unsent());
        assertEquals(65536, s.mp().retention.retained());
        assertEquals(budget.limit(), budget.used());
        assertEquals(before - 65536, s.mp().retention.retainRoom());
    }

    @Test void twoRefilledHandoffsAndRenewedLimitationAreRequired() {
        var refill = new Refill(0);
        refill.handed(500_000);
        refill.accepted(500_000);
        refill.limited(4 * Time.MILLISECOND);
        assertEquals(0, refill.prediction(8 * Time.MILLISECOND));
        refill.handed(500_000);
        refill.accepted(600_000);
        assertEquals(0, refill.prediction(8 * Time.MILLISECOND));
        refill.limited(8 * Time.MILLISECOND);
        assertEquals(1_000_000, refill.prediction(8 * Time.MILLISECOND));
        assertEquals(500_000, refill.prediction(4 * Time.MILLISECOND));
        assertEquals(0, refill.prediction(0));
    }

    @Test void staleWithdrawalCannotClearAReplacementAndOneHandoffCannotProveRefill() throws Exception {
        var s = highBDP(CoreConfig.builder().sendBuffer(65536));
        Stream st = new Stream(true, true);
        var old = Waiter.inert();
        var replacement = Waiter.inert();
        s.send.waitWrite(st, old, 20);
        s.send.waitWrite(st, replacement, 42);
        s.send.cancelWriteWait(st, old);
        assertEquals(42, st.demand());
        var episode = st.snd.refill;
        var handoff = new WriteHandoff();
        handoff.observe(now -> episode.handed(12));
        handoff.observe(now -> episode.handed(17));
        handoff.dispatched(2);
        episode.accepted(20);
        episode.accepted(9);
        episode.limited(4);
        assertEquals(0, episode.prediction(4));
        s.send.cancelWriteWait(st, replacement);
        assertEquals(0, st.demand());
        assertNull(st.snd.refill);
        s.finishClose();
    }

    @Test void onlyAnOutstandingWriteAddsDemand() throws Exception {
        Session s = highBDP(CoreConfig.builder().sendBuffer(65536));
        Stream st = new Stream(true, true);
        assertEquals(65536, s.send.write(st, java.nio.ByteBuffer.allocate(65537), false));
        assertEquals(st.unsent(), st.demand());
        var waiter = Waiter.inert();
        s.send.waitWrite(st, waiter, 5 << 20);
        assertEquals(st.unsent() + (5 << 20), st.demand());
        s.send.cancelWriteWait(st, waiter);
        assertEquals(st.unsent(), st.demand());
    }

    @Test void fullSessionBufferKeepsOnlyTheSmallDirectionException() {
        Session s = highBDP(); Poke.set(s, "path", s.singlePath());
        Stream bulk = new Stream(true, true);
        Poke.set(bulk.snd.q(), "end", s.cfg.sendBuffer()); s.conn.refresh(bulk);
        assertEquals(Stream.SMALL_HELD, s.send.sendRoom(new Stream(true, true)));
    }
    @Test void explicitStreamLimitCanBeSmallerThanTheSessionFloor() {
        Session s = highBDP(); Poke.set(s, "path", s.singlePath()); Stream stream = new Stream(true, true);
        s.send.setSendBuffer(stream, 32 << 10); assertEquals(32 << 10, s.send.sendRoom(stream));
    }
}
