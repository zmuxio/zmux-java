package io.zmux;

import java.util.function.Consumer;

/**
 * A thread-safe memory ledger shared by listeners and standalone sessions.
 * Supply the same budget instance to their configuration builders to combine
 * commitments. Per-listener receive-growth limits still apply.
 *
 * <p>Pressure pauses optional growth. Under persistent exhaustion a listener
 * can reclaim the suspended session with the largest refundable balance.
 * Inspect the budget's {@link #snapshot()} or the session's memory statistics
 * for a detached reading. A busy pressure observer receives the latest
 * transition in place of any pending notification.
 */
public final class MemoryBudget {
    final io.zmux.internal.memory.MemoryBudget ledger;

    private MemoryBudget(long bytes) {
        ledger = new io.zmux.internal.memory.MemoryBudget(bytes, null);
    }

    // Configurations share the caller's live ledger across builds and sessions.
    java.util.function.Supplier<MemoryBudget> sharedSource() { return () -> this; }

    /** Creates a budget in bytes. Zero refuses admissions. */
    public static MemoryBudget create(long bytes) {
        if (bytes < 0) throw new IllegalArgumentException("negative memory budget");
        return new MemoryBudget(bytes);
    }

    /** An unbounded ledger. Commitments remain visible and can be limited later. */
    public static MemoryBudget unlimited() { return new MemoryBudget(Long.MAX_VALUE); }

    /** The live byte limit, Long.MAX_VALUE when unlimited. */
    public long limit() { return ledger.limit(); }

    /** Changes the limit atomically. A value below existing commitments is rejected. */
    public void setLimit(long bytes) { ledger.limit(bytes); }

    /** Committed bytes including reservations, pinned backing and outstanding loans. */
    public long used() { return ledger.used(); }

    /** Reads the maintained ledger without visiting sessions, flows or allocations. */
    public MemorySnapshot snapshot() { return ledger.snapshot(); }

    /** Whether this budget is currently under pressure. */
    public boolean pressure() { return ledger.pressure(); }

    /**
     * Registers an independent recipient. Closing discards any pending notification.
     * @throws IllegalStateException if the budget cannot fund notification storage
     */
    public AutoCloseable subscribePressure(Consumer<PressureEvent> callback) {
        return ledger.subscribePressure(callback);
    }

    /**
     * Replaces the serial, off-loop transition hook. Null clears the hook.
     * Its fixed delivery slot is part of the budget object and never counts toward used().
     */
    public MemoryBudget onPressure(Consumer<PressureEvent> hook) {
        ledger.onPressure(hook);
        return this;
    }
}
