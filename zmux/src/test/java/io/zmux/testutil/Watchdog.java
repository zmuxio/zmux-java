package io.zmux.testutil;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * The one hard limit of every test wait. A wait that is not over by then is a bug of the test or of the product, not a
 * slow machine: it fails with the state it was waiting on instead of hanging the run.
 */
public final class Watchdog {
    private Watchdog() {}

    public static final Duration DURATION = Duration.ofSeconds(30);

    /** The {@link System#nanoTime()} deadline of a wait that starts now. */
    public static long deadline() { return System.nanoTime() + DURATION.toNanos(); }

    /** The nanoseconds left until {@code deadline}, or an {@link AssertionError} naming {@code what} and its {@code state}. */
    public static long remaining(long deadline, String what, Supplier<?> state) {
        long left = deadline - System.nanoTime();
        if (left <= 0) throw expired(what, state);
        return left;
    }

    public static AssertionError expired(String what, Supplier<?> state) {
        return new AssertionError(what + " did not happen within " + DURATION + "; state: " + state.get());
    }
}
