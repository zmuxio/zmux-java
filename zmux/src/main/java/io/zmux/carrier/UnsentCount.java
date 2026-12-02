package io.zmux.carrier;

import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The bytes an adapter handed to its channel whose write has not completed: the count an adapter
 * reports as {@link PipeWriter#unsent()} when its carrier cannot tell the kernel's backlog. The
 * adapter changes it on its own thread and the driver reads it from any thread.
 */
public final class UnsentCount {
    private final AtomicLong bytes = new AtomicLong();

    /** A count of zero. */
    public UnsentCount() {}

    /** Counts n bytes as handed to the channel. */
    public void handed(long n) { bytes.addAndGet(n); }

    /** Stops counting n bytes once their write completed, whatever its outcome. */
    public void completed(long n) { bytes.addAndGet(-n); }

    /** The current count, always present, so the first poll declares the capability to the core. */
    public OptionalLong report() { return OptionalLong.of(bytes.get()); }
}
