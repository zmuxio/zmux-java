package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.loop.ControlledSession;
import org.junit.jupiter.api.Test;

class ReleaseOwnershipTest {
    @Test void handleAndBothSpliceDirectionsShareOneTerminalRelease() throws Exception {
        var budget = MemoryBudget.unlimited();
        var host = new ControlledSession(CoreConfig.builder().budget(budget.ledger).build());
        var session = new ZmuxSession(host.owner, host.core, null, null);
        var stream = host.core.streams().openStream(true);
        var handle = new ZmuxStream(session, host.owner.lanes.of(stream), Preamble.EMPTY);
        host.runPending();
        var first = handle.releaseCompletion();
        handle.close();
        assertSame(first, handle.releaseCompletion());
        assertFalse(first.isDone());
        assertEquals(1, host.pending());
        host.runPending();
        assertTrue(first.isDone());
        assertSame(first, handle.releaseCompletion());
        assertEquals(0, host.pending());
        host.core.finishUnstarted();
        assertEquals(0, budget.used());
    }
}
