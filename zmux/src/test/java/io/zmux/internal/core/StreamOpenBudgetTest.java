package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.memory.MemoryBudget;
import org.junit.jupiter.api.Test;

/** Receive-window growth never starves a required stream open. */
class StreamOpenBudgetTest {
    private static final long LOCAL_BIDI = ReceiveLayout.STREAM_CHARGE + SendBacking.FLOOR;

    @Test void windowGrowthLeavesTheNextLocalStreamFunded() {
        var budget = new MemoryBudget(64L << 20, null);
        var credit = ConnFlow.reserveInitial(budget, ConnFlow.MIN_INITIAL_WINDOW, false, false);
        try {
            long advertised = credit.window();
            // Auto-tuning asks for more than the budget can back.
            long granted = credit.commit(advertised, Long.MAX_VALUE >> 8);
            assertTrue(granted > advertised);
            long room = budget.limit() - budget.used();
            assertTrue(room >= LOCAL_BIDI && room < LOCAL_BIDI + ConnFlow.RECEIVE_COST, "room " + room);
            assertEquals(1, credit.reserveStreams(1, ReceiveLayout.STREAM_CHARGE, SendBacking.FLOOR),
                    "the window took the stream's funding");
            // A released direction stays out of the window's reach.
            credit.releaseStream(ReceiveLayout.STREAM_CHARGE, SendBacking.FLOOR);
            assertEquals(granted, credit.commit(granted, Long.MAX_VALUE >> 8));
            assertEquals(1, credit.reserveStreams(1, ReceiveLayout.STREAM_CHARGE, SendBacking.FLOOR));
        } finally {
            credit.close();
        }
        assertEquals(0, budget.used());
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
            budget.release(room);
            assertEquals(1, wakes.get(), "the opener was not woken");
            session.receiveRoom();
            assertNotNull(session.streams().openStream(true));
        } finally {
            session.finishClose();
        }
    }
}
