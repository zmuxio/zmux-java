package io.zmux.internal.buffer;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** One prepaid write workspace. Retained carrier views postpone reuse and physical release. */
public final class WriteWorkspace {
    private static final int CLOSED = Integer.MIN_VALUE;
    private static final int RETURNING = 1 << 30;
    private final AtomicInteger holds = new AtomicInteger();
    // Published before setting CLOSED. A final return observes it through holds.
    private CompletableFuture<Void> drained;
    private volatile Runnable writable;

    // A wrapper or loop move may change the session view. Keep history
    // attributed to the exact physical lease that funded this workspace.
    private io.zmux.internal.memory.SharedMemory.Carrier lease;

    public void fundHistory(io.zmux.internal.memory.SharedMemory.Carrier carrier) {
        lease = carrier;
    }

    public boolean history(long bytes) {
        if (lease == null) return false;
        lease.history(bytes);
        return true;
    }

    public boolean available() { return holds.get() == 0; }

    public void onWritable(Runnable writable) { this.writable = writable; }

    public boolean tryTake() { return holds.compareAndSet(0, 1); }

    /** Acquires a user's reference while the workspace's batch is valid. */
    public Runnable retain(Runnable release) {
        for (int state = holds.get(); ; state = holds.get()) {
            int count = state & ~CLOSED;
            if (count == 0 || count >= RETURNING - 1) throw new IllegalStateException("write workspace has no retainable batch");
            if (holds.compareAndSet(state, state + 1)) break;
        }
        var open = new AtomicBoolean(true);
        return () -> {
            if (open.compareAndSet(true, false)) giveBack(release, true);
        };
    }

    /** Returns one reference. Cleanup precedes publishing a reusable or drained workspace. */
    public void giveBack(Runnable cleanup, boolean external) {
        for (int state = holds.get(); ; state = holds.get()) {
            int count = state & ~CLOSED;
            if (count == 0 || count >= RETURNING) throw new IllegalStateException("write workspace already returned");
            int next = count == 1 ? (state & CLOSED) | RETURNING : state - 1;
            if (!holds.compareAndSet(state, next)) continue;
            if (count != 1) return;
            try {
                if (cleanup != null) cleanup.run();
            } finally {
                int before = holds.getAndUpdate(current -> current & CLOSED);
                if ((before & CLOSED) != 0) completion().complete(null);
                else if (external) {
                    Runnable ready = writable;
                    if (ready != null) ready.run();
                }
            }
            return;
        }
    }

    private synchronized CompletableFuture<Void> completion() {
        if (drained == null) drained = new CompletableFuture<>();
        return drained;
    }

    /** Stops new owners after physical close. Already retained views still own their pins. */
    public CompletionStage<Void> drain() {
        var done = completion();
        if ((holds.getAndUpdate(current -> current | CLOSED) & ~CLOSED) == 0) done.complete(null);
        return done;
    }

    public CompletionStage<Void> closeAfter(CompletionStage<Void> physicalClose) {
        var done = completion();
        physicalClose.whenComplete((v, error) -> drain());
        return done;
    }
}
