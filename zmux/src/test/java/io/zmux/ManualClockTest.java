package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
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
        var clock = new SpliceHooksTest.ManualClock();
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
}
