package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.memory.SharedMemory;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A limit below what is committed, and the share of the free bytes that offers may hold. */
@Timeout(20)
final class BudgetLimitTest {
    private static SharedMemory.Receive account(MemoryBudget budget, long window) {
        return budget.reserveReceive(new SharedMemory.Admission(window, window, 1, 0, 0, 0, 0, 1, 1, 1, SharedMemory.SendSpace.NONE), false);
    }

    @Test void nothingIsGrantedUntilReleasesReachALoweredLimit() {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var account = account(budget, 10);
        assertTrue(budget.tryCharge(990));
        budget.limit(100);
        var over = budget.snapshot();
        assertEquals(1000, over.committed());
        assertEquals(100, over.limit());
        assertTrue(over.pressure());
        assertEquals(1, over.sequence());
        assertEquals(0, over.protectedBytes());
        assertFalse(budget.tryCharge(1));
        assertFalse(account.reserveView(1));

        var request = new Object();
        account.register(request, 40, 40, 0, false, () -> {});
        budget.limit(80);
        budget.release(900);
        assertEquals(1, budget.snapshot().sequence(), "still over the limit: no new transition");
        assertEquals(0, account.offered(request));
        budget.release(59); // 41 used, 39 free
        assertEquals(0, account.offered(request));
        assertFalse(budget.pressure());
        budget.release(1);
        assertEquals(40, account.offered(request));
        assertEquals(80, budget.used());
        assertEquals(3, budget.snapshot().sequence());

        budget.limit(0);
        assertEquals(40, account.offered(request), "an unclaimed grant stays");
        assertTrue(account.claim(request, 40, SharedMemory.Receive.Use.VIEW));
        account.releaseView(40);
        account.close();
        budget.release(30);
        assertEquals(0, budget.used());
    }

    @Test void aChargeAndALowerLimitAreOneOrder() {
        var charged = new MemoryBudget(100, null);
        assertTrue(charged.tryCharge(60));
        charged.limit(50);
        assertEquals(60, charged.used());
        assertTrue(charged.pressure());

        var lowered = new MemoryBudget(100, null);
        lowered.limit(50);
        assertFalse(lowered.tryCharge(60));
        assertEquals(0, lowered.used());
        assertFalse(lowered.pressure());
        lowered.limit(50);
        assertEquals(0, lowered.snapshot().sequence());
        assertThrows(IllegalArgumentException.class, () -> lowered.limit(-1));
    }

    @Test void aSettlementReusesWhatItReleasedAboveTheLimit() {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var account = account(budget, 10);
        assertTrue(account.reserveView(20));
        budget.limit(5);
        account.beginSettlement();
        try {
            account.releaseView(20);
            assertFalse(account.reserveView(21));
            assertTrue(account.reserveView(20), "an exchange adds nothing");
        } finally {
            account.endSettlement(null);
        }
        assertEquals(30, budget.used());
        assertEquals(1, budget.snapshot().sequence());
        account.releaseView(20);
        account.close();
        assertEquals(0, budget.used());
    }

    // The session's send space is paid. Waiting for it stays a temporary shortage however far the limit falls.
    @Test void aWriterWaitsForTheSendSpaceUnderAnyLimit() {
        for (long limit : new long[] {0, 1, SendBacking.BLOCK_CHARGE}) {
            var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
            var session = new Session(CoreConfig.builder().budget(budget).build(), 0);
            var conn = session.conn;
            assertEquals(1, conn.reserveStreams(1, false, true));
            var direction = new Stream(false, true).snd;
            direction.credit(1);
            var backing = conn.newBacking(direction, true);
            budget.limit(limit);
            var held = new ArrayList<io.zmux.internal.buffer.ReadBuf>();
            for (var block = backing.block(); block != null; block = backing.block()) held.add(block);
            assertEquals(SendBacking.SPACE / SendBacking.BLOCK_CHARGE, held.size());
            long used = budget.used();

            var one = backing.minimum(null, 1, 0, 0);
            assertFalse(backing.impossible(one));
            var wakes = new AtomicInteger();
            backing.waitForBacking(one, wakes::incrementAndGet);
            budget.limit(limit + 1);
            budget.limit(limit);
            assertEquals(0, wakes.get());
            held.removeLast().unref();
            assertEquals(1, wakes.get());
            held.add(backing.block());
            assertNotNull(held.getLast());
            assertEquals(used, budget.used());
            // More than the send space can never fit beside the session.
            assertTrue(backing.impossible(backing.minimum(null, Math.toIntExact(SendBacking.SPACE), 0, 0)));

            held.forEach(io.zmux.internal.buffer.ReadBuf::unref);
            backing.close(() -> conn.releaseStreams(1, false, true));
            session.abandon();
            assertEquals(0, budget.used());
        }
    }

    // A total beyond 64 bits must not wrap into room for a waiting head or a possible request.
    @Test void wideSlotTotalsStayImpossible() {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var a = account(budget, 10);
        var b = account(budget, 10);
        assertTrue(a.raiseSlots(1L << 62, 4, 0, 0)); // 2^64: its low 64 bits are zero
        assertTrue(b.raiseSlots(1L << 62, 1, 0, 0));
        budget.limit(1000);
        assertTrue(budget.snapshot().overflow());
        assertEquals(SharedMemory.Decision.IMPOSSIBLE, a.decide(1, 1));
        assertFalse(budget.tryCharge(1));
        assertNull(budget.reserveReceive(new SharedMemory.Admission(1, 1, 1, 0, 0, 0, 0, 1, 1, 1, SharedMemory.SendSpace.NONE), true));
        a.close();
        b.close();
        assertEquals(0, budget.used());
        assertTrue(budget.tryCharge(1000));
        budget.release(1000);
    }

    // Room is kept for the oldest waiter while it fits beside every session, or may use its own workspace.
    @Test void onlyAPossibleHeadIsProtected() {
        for (long minimum : new long[] {0, 60}) {
            var budget = new MemoryBudget(120, null);
            var other = account(budget, 50);
            var account = account(budget, 10);
            assertTrue(budget.tryCharge(45));
            var head = new Object();
            account.register(head, 60, minimum, 0, false, () -> {});
            assertTrue(account.reserveView(1));
            assertEquals(14, budget.snapshot().protectedBytes());
            budget.limit(110); // 50 remain beside both sessions
            assertEquals(minimum == 0 ? 4 : 0, budget.snapshot().protectedBytes());
            assertEquals(minimum != 0, budget.tryCharge(1));
            budget.limit(100);
            assertEquals(0, budget.snapshot().protectedBytes());
            assertEquals(0, account.offered(head));
            other.close();
            assertEquals(0, account.offered(head));
            budget.release(minimum == 0 ? 45 : 46);
            assertEquals(60, account.offered(head));
            account.withdraw(head);
            account.releaseView(1);
            account.close();
            assertEquals(0, budget.used());
        }
    }

    @Test void offersLeaveAsMuchRoomAsTheyHold() {
        long limit = 32L << 20;
        var budget = new MemoryBudget(limit, null);
        var cfg = CoreConfig.builder().budget(budget).build();
        var offers = new ArrayList<ReceiveGrant>();
        for (;;) {
            ReceiveGrant offer;
            try { offer = ReceiveGrant.offer(cfg); }
            catch (SharedMemory.Unavailable unfunded) { break; }
            offers.add(offer);
            assertTrue(budget.used() <= limit - budget.used(), offers.size() + " offers hold " + budget.used());
        }
        assertTrue(offers.size() > 1);
        assertFalse(budget.pressure());
        long held = budget.used();
        // An identified session is not bound by the share.
        try (var session = ReceiveGrant.reserve(cfg)) {
            assertEquals(cfg.local().initialMaxData, session.config().local().initialMaxData);
        }
        assertEquals(held, budget.used());

        // Identification frees the share, not the memory.
        var first = offers.getFirst();
        first.identified();
        first.identified();
        assertEquals(held, budget.used());
        ReceiveGrant.offer(cfg).close();
        for (var offer : offers) { offer.close(); offer.close(); }
        assertEquals(0, budget.used());

        // Every end left the sum exactly once: as much can be offered again.
        var again = new ArrayList<ReceiveGrant>();
        for (int i = 0; i < offers.size(); i++) again.add(ReceiveGrant.offer(cfg));
        assertEquals(held, budget.used());
        assertThrows(SharedMemory.Unavailable.class, () -> ReceiveGrant.offer(cfg));
        again.forEach(ReceiveGrant::close);
        assertEquals(0, budget.used());
    }

    @Test void offersMadeWithoutALimitCountOnceOneIsSet() {
        var budget = new MemoryBudget(SharedMemory.UNLIMITED, null);
        var cfg = CoreConfig.builder().budget(budget).build();
        try (var first = ReceiveGrant.offer(cfg)) {
            long each = budget.used();
            budget.limit(3 * each);
            // Two units are free, one is already offered: half a unit is left for another offer.
            try (var second = ReceiveGrant.offer(cfg)) {
                assertTrue(budget.used() - each <= each / 2);
                assertTrue(second.config().local().initialMaxData < first.config().local().initialMaxData);
            }
        }
        assertEquals(0, budget.used());
    }
}
