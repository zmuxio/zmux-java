package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The manual test clock paired with {@link ClockDomain}: the domain turns a deadline into a delay
 * from one reading, and the clock must add that delay to the same reading. Adding it to a later
 * reading lands the wake late by however far the clock moved in between (the CloseHandOffTest
 * timeout): here the clock moves during the domain's own reading, deterministically.
 */
@Timeout(10)
class ManualClockTest {
    @Test void aWakeFiresAtItsDeadlineWhenTheClockMovesWhileItIsArmed() {
        var clock = new ManualClock();
        var domain = clock.domain();
        var fired = new AtomicBoolean();
        long deadline = 100;
        // Another thread's advance, landing between the domain's reading and the clock's conversion.
        clock.afterNextRead(() -> clock.advance(Duration.ofNanos(10)));
        domain.schedule(deadline, () -> fired.set(true));
        assertEquals(10, clock.now(), "the clock moved while the wake was armed");
        clock.advance(Duration.ofNanos(deadline - 1 - clock.now()));
        assertFalse(fired.get(), "not before its deadline");
        clock.advance(Duration.ofNanos(1));
        assertTrue(fired.get(), "at its deadline, not 10 ns later");
    }

    @Test void hostKeepsOneDomainAndDefersOvertakenDelaysUntilPumped() {
        var clock = ManualClock.host();
        var domain = clock.domain();
        var fired = new AtomicBoolean();
        clock.afterNextRead(() -> clock.advance(20));
        domain.schedule(10, () -> fired.set(true));
        assertSame(domain, clock.domain());
        assertEquals(List.of(10L), clock.pending());
        assertFalse(fired.get());
        assertTrue(clock.advanceWithin(0));
        assertTrue(fired.get());
        assertEquals(20, clock.now());

        var eager = ManualClock.eagerHost();
        fired.set(false);
        eager.afterNextRead(() -> eager.advance(20));
        eager.domain().schedule(10, () -> fired.set(true));
        assertTrue(fired.get());
        assertTrue(eager.pending().isEmpty());
    }

    @Test void hostDispatchesInDeadlineOrderAndAllowsCancellationBetweenCallbacks() {
        var clock = ManualClock.host();
        var calls = new ArrayList<Integer>();
        var cancel = clock.domain().schedule(20, () -> calls.add(3));
        clock.domain().schedule(10, () -> { calls.add(1); cancel.run(); });
        clock.domain().schedule(10, () -> calls.add(2));
        clock.advance(20);
        assertEquals(List.of(1, 2), calls);
    }

    @Test void spliceTakesTheWholeDueBatchInRegistrationOrder() {
        var clock = new ManualClock();
        var calls = new ArrayList<Integer>();
        var cancel = clock.schedule(20, () -> calls.add(1));
        clock.schedule(10, () -> { calls.add(2); cancel.run(); });
        clock.jump(Duration.ofNanos(20));
        assertEquals(List.of(10L, 20L), clock.pending());
        assertEquals(0, clock.domain().now());
        clock.advance(Duration.ZERO);
        assertEquals(List.of(1, 2), calls);
    }

    @Test void cacheOnlyRejectsTimers() {
        var clock = ManualClock.cacheOnly(Instant.EPOCH);
        assertThrows(IllegalStateException.class, () -> clock.domain().schedule(1, () -> {}));
    }
}
