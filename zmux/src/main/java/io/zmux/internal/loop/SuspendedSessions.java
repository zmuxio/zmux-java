package io.zmux.internal.loop;

import io.zmux.internal.core.SessionState;
import io.zmux.internal.memory.MemoryBudget;

import java.util.LinkedHashMap;

/** Pressure policy for one budget. A published snapshot is also a suspension generation. */
public final class SuspendedSessions {
    private final MemoryBudget budget;
    private LinkedHashMap<SessionRuntime, SessionRuntime.Resources> held;
    private boolean pending;

    public SuspendedSessions(MemoryBudget budget) { this.budget = budget; }

    synchronized void publish(SessionRuntime driver, SessionRuntime.Resources view) {
        if (view.state() == SessionState.SUSPENDED) {
            if (held == null) held = new LinkedHashMap<>();
            held.put(driver, view);
        } else if (held != null) held.remove(driver);
        reconcile();
    }

    public synchronized void reconcile() {
        while (!pending && held != null && !held.isEmpty() && budget.exhausted()) {
            SessionRuntime largest = largest();
            if (largest == null) return;
            var generation = held.get(largest);
            pending = true;
            if (largest.loop().tryExecute(() -> evict(largest, generation))) return;
            pending = false;
            held.remove(largest);
        }
    }

    private SessionRuntime largest() {
        SessionRuntime largest = null;
        long best = 0;
        for (var owner : held.keySet()) {
            // Provider returns and ownership transfers may change the
            // projection without advancing the suspended owner's loop.
            long refundable = owner.core().netReleasable();
            if (refundable > best) {
                best = refundable;
                largest = owner;
            }
        }
        return largest;
    }

    private void evict(SessionRuntime driver, SessionRuntime.Resources generation) {
        try {
            synchronized (this) {
                if (!budget.exhausted() || held.get(driver) != generation || largest() != driver) return;
            }
            if (driver.resources() == generation && driver.core().state() == SessionState.SUSPENDED) {
                driver.core().closeResumeTimeout();
                driver.markDirty();
            }
            driver.publishResources();
        } finally {
            synchronized (this) {
                pending = false;
                reconcile();
            }
        }
    }
}
