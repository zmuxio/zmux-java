package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A local hold's settled wait fails once the attachment is on its way out. */
@Timeout(30)
class HoldSettleEndingTest {
    private static Pipe held(Session s) {
        Pipe p = PipeTargetTest.appendOut(s, true, Attach.OUT_ACTIVE, Attach.IN_OPEN);
        p.setLocalHold(true);
        return p;
    }

    private static void assertEnding(Session s, Pipe p) {
        var e = assertThrows(CoreException.class, () -> s.mp().holdSettle.attempt(p.id, new long[1], Waiter.inert()));
        assertEquals(CoreException.Reason.INVALID, e.reason());
    }

    @Test void outboundClosed() throws Exception {
        Session s = PipeTargetTest.session();
        Pipe p = held(s);
        assertFalse(s.mp().holdSettle.attempt(p.id, new long[1], Waiter.inert()), "a live hold waits");
        Poke.set(p.mp().health, "out", Attach.OUT_CLOSED);
        assertEnding(s, p);
    }

    @Test void joinConfirmationFailed() throws Exception {
        Session s = PipeTargetTest.session();
        Pipe p = held(s);
        Poke.set(p.mp(), "handshaking", true); // its join is not confirmed yet
        Poke.set(p.mp().health, "in", Attach.IN_ENDED);
        assertEnding(s, p);
    }
}
