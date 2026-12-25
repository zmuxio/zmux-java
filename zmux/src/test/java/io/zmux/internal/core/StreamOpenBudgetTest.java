package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.memory.MemoryBudget;
import org.junit.jupiter.api.Test;

/** Receive-window growth never starves a required stream open. */
class StreamOpenBudgetTest {
    private static final long LOCAL_BIDI = ReceiveLayout.STREAM_CHARGE + SendBacking.PREAMBLE_CHARGE;

    @Test void acceptedFootprintCohortCrossesInitialCredit() throws Exception {
        var budget = new MemoryBudget(128L << 20, null);
        var ends = new Session[2];
        for (int i = 0; i < 2; i++) {
            var role = CoreConfig.Role.values()[i];
            ends[i] = new Session(CoreConfig.builder().budget(budget).role(role).transportRole(role).build(), 0);
            var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
            ends[i].attachBootstrap(info, info);
        }
        Session a = ends[0], b = ends[1];
        HeldControlTest.pump(a, b);
        for (int i = 0; i < 203; i++) {
            var writer = a.streams.openStream(true);
            long id = a.streams.pinId(writer);
            a.streams.flush(writer);
            HeldControlTest.pump(a, b);
            var reader = b.streams.acceptStream(true);
            assertNotNull(reader, "pair " + i);
            assertEquals(id, reader.id);
        }
        a.finishClose();
        b.finishClose();
        assertEquals(0, budget.used());
    }

    @Test void windowGrowthLeavesTheNextLocalStreamFunded() {
        var budget = new MemoryBudget(64L << 20, null);
        var credit = ConnFlow.reserveInitial(budget, ConnFlow.MIN_INITIAL_WINDOW, 0, 0, false, 65535, false);
        try {
            long advertised = credit.window();
            long granted = credit.growWindow(credit.windowAllowance());
            assertTrue(granted > advertised);
            long room = budget.limit() - budget.used();
            long keep = LOCAL_BIDI + 65535 * ConnFlow.RECEIVE_COST + 1;
            assertTrue(room >= keep && room < keep + ConnFlow.RECEIVE_COST, "room " + room);
            assertEquals(1, credit.reserveStreams(1, ReceiveLayout.STREAM_CHARGE, SendBacking.PREAMBLE_CHARGE),
                    "the window took the stream's funding");
            // A released direction stays out of the window's reach.
            credit.releaseStreams(1, ReceiveLayout.STREAM_CHARGE, SendBacking.PREAMBLE_CHARGE);
            assertEquals(granted, credit.growWindow(Long.MAX_VALUE >> 8));
            assertEquals(1, credit.reserveStreams(1, ReceiveLayout.STREAM_CHARGE, SendBacking.PREAMBLE_CHARGE));
        } finally {
            credit.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void aMinimumUnitThatNeedsItsOwnSessionToCloseIsImpossible() throws Exception {
        var memory = new MemoryBudget(64L << 20, null);
        var session = new Session(CoreConfig.builder().budget(memory).build(), 0);
        memory.limit(memory.used());
        assertTrue(session.streams.openImpossible(true));
        var error = assertThrows(CoreException.class, () -> session.streams.openStream(true));
        assertEquals(CoreException.Reason.MEMORY_BUDGET, error.reason());
        memory.limit(memory.used() + LOCAL_BIDI);
        assertFalse(session.streams.openImpossible(true));
        assertNotNull(session.streams.openStream(true));
        session.finishClose();
        assertEquals(0, memory.used());
    }

    @Test void aBidirectionalOpenerRetriesAfterTheBudgetReleases() throws Exception {
        var budget = new MemoryBudget(64L << 20, null);
        var config = CoreConfig.builder().budget(budget);
        config.local().maxStreamsBidi = 0;
        config.local().maxStreamsUni = 0;
        var session = new Session(config.build(), 0);
        var wakes = new java.util.concurrent.atomic.AtomicInteger();
        try {
            session.onReceiveRoom(wakes::incrementAndGet);
            long room = budget.limit() - budget.used();
            assertTrue(budget.tryCharge(room));
            var refused = assertThrows(CoreException.class, () -> session.streams().openStream(true));
            assertEquals(CoreException.Reason.MEMORY_BUDGET, refused.reason(), "the try variant fails at once");
            assertEquals(0, wakes.get());
            var request = new Waiter() { @Override public void wake() { wakes.incrementAndGet(); } };
            session.waitOpenMemory(true, request);
            budget.release(LOCAL_BIDI);
            assertEquals(1, wakes.get(), "only the blocking opener was woken");
            session.receiveRoom();
            assertFalse(budget.tryCharge(1));
            assertThrows(CoreException.class, () -> session.streams().openStream(true));
            assertNotNull(session.streams().openStream(true, request));
            budget.release(room - LOCAL_BIDI);
        } finally {
            session.finishClose();
        }
    }
}
