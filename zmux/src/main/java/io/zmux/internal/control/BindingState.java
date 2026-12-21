package io.zmux.internal.control;

import io.zmux.control.SessionControl;

/** Session-owned counters and the current controller generation. */
public final class BindingState {
    public long controlGeneration; // Session-loop owned.
    public final java.util.concurrent.atomic.AtomicReference<SessionControl> control = new java.util.concurrent.atomic.AtomicReference<>();

    private final java.util.concurrent.atomic.AtomicLong capacityAttempts = new java.util.concurrent.atomic.AtomicLong();

    public void bindBootstrapAttempt(long id) {
        if (!capacityAttempts.compareAndSet(0, id)) throw new IllegalStateException("bootstrap attempt already registered");
    }

    public volatile Runnable beforeStart = () -> {};
    public volatile Runnable beforeEntryDeadline = () -> {};
    public volatile Runnable beforeConfirmedReport = () -> {};
    public volatile Runnable afterStartRefused = () -> {};
    public volatile Runnable afterOpenerReturned = () -> {};
    public volatile java.util.function.Consumer<Runnable> cancellationNotifier =
            notify -> io.zmux.internal.platform.ZmuxThreads.execute("zmux-attempt-cancellation", notify);

    private long capacityBatches;

    public long nextCapacityBatch() { return ++capacityBatches; }

    public long nextCapacityAttempt() {
        return capacityAttempts.updateAndGet(previous -> {
            if (previous == -1L) throw new IllegalStateException("attempt IDs exhausted");
            return previous + 1;
        });
    }

}
