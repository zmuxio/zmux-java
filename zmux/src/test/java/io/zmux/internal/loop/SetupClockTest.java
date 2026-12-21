package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.ManualClock;
import io.zmux.internal.core.Time;
import io.zmux.internal.loop.SetupClock.Bound;
import org.junit.jupiter.api.Test;

/** Each setup phase has one origin and one bound. */
class SetupClockTest {
    private static final long HANDSHAKE = 100, FIRST = 10, PENDING = 30;

    private static SetupClock at(long now) { return new SetupClock(new ManualClock().domain(), HANDSHAKE, FIRST, PENDING, now); }

    private static void bound(SetupClock c, long deadline, Bound bound) {
        assertEquals(deadline, c.deadline());
        assertEquals(Bound.NONE, c.expired(deadline - 1));
        assertEquals(bound, c.expired(deadline));
    }

    @Test void theOuterHandshakeIsBoundFromTheArrival() {
        var c = at(5);
        bound(c, 105, Bound.CARRIER);
        assertFalse(c.outerComplete(105), "complete too late");
        assertTrue(c.outerComplete(60));
        bound(c, 70, Bound.FIRST_RECORD);
        assertEquals(160, c.handshakeDeadline());
        assertEquals(105, c.carrierDeadline());
    }

    @Test void anAdmissionHasItsOwnBoundAndThenTheFirstRecord() {
        var c = at(0);
        assertTrue(c.outerComplete(1));
        c.decide(1, 50);
        bound(c, 51, Bound.PEEK);
        c.admitted(40);
        bound(c, 50, Bound.FIRST_RECORD);
    }

    @Test void aCarrierHandedOverLaterKeepsTheDeadlineItWaitedUnder() {
        var peeked = at(0);
        peeked.outerComplete(1);
        peeked.decide(1, 50);
        peeked.decide(20, 50);
        bound(peeked, 51, Bound.PEEK);
        var first = at(0);
        first.outerComplete(1);
        first.admitted(8);
        bound(first, 11, Bound.FIRST_RECORD);
    }

    /** The clock is the host's code: it may wait for another thread that asks for the setup. */
    @Test void theHostClockIsReadOutsideTheSetupLock() {
        var setup = new CarrierSetup();
        setup.clock(() -> {
            assertFalse(java.util.concurrent.CompletableFuture.supplyAsync(setup::finished).orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join());
            return at(0);
        });
        assertEquals(HANDSHAKE, setup.clock().deadline());
    }

    @Test void aDeclaredHandshakeRunsUnderTheCarrierBoundAndRestartsTheFirstRecord() {
        var c = at(0);
        c.outerComplete(1);
        c.beginHandshake(5);
        bound(c, 100, Bound.CARRIER);
        assertTrue(c.commit(99));
        assertEquals(Time.NEVER, c.deadline(), "nothing cuts a commit short");
        assertEquals(Bound.NONE, c.expired(1000));
        c.endHandshake(500);
        bound(c, 510, Bound.FIRST_RECORD);
        c.session(true);
        bound(c, 510, Bound.FIRST_RECORD);
        c.session(false);
        bound(c, 600, Bound.HANDSHAKE);
    }

    @Test void anExpiredPhaseStaysExpired() {
        var c = at(0);
        c.outerComplete(0);
        c.beginHandshake(10);
        assertEquals(Bound.FIRST_RECORD, c.expired(10));
        var late = at(0);
        late.outerComplete(0);
        late.beginHandshake(1);
        assertFalse(late.commit(100));
    }

    @Test void anUndeclaredTransformDoesNotRestartTheFirstRecord() {
        var c = at(0);
        c.outerComplete(0);
        c.endHandshake(8);
        bound(c, 10, Bound.FIRST_RECORD);
    }

    @Test void aPairRestartsWithItsMatchUnderTheEarlierArrival() {
        var up = at(20);
        var down = at(3);
        up.awaitPartner(20);
        bound(up, 120, Bound.PAIRING);
        up.pair(down, 90);
        bound(up, 100, Bound.FIRST_RECORD);
        assertEquals(103, up.carrierDeadline());
        assertEquals(190, up.handshakeDeadline());
    }

    @Test void aJoinKeepsTheDeadlineItGot() {
        var c = at(0);
        c.outerComplete(0);
        c.join(c.pendingJoinDeadline(7));
        bound(c, 37, Bound.JOIN);
    }
}
