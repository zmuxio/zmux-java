package io.zmux.control;

import java.util.concurrent.CompletableFuture;

/**
 * A versioned change signal. A waiter reads {@link #version()} before it reads the state it decides on, and waits with
 * {@link #after}: a change signalled between the two readings is not lost, because the version has moved.
 */
final class ChangeSignal {
    private long version;
    private CompletableFuture<Void> next;

    /** The current version; read it before the state a wait depends on. */
    synchronized long version() { return version; }

    /** Records a change; call it once the changed state is visible to any reader that sees the new version. */
    void signal() {
        CompletableFuture<Void> waiting;
        synchronized (this) {
            version++;
            waiting = next;
            next = null;
        }
        if (waiting != null) waiting.complete(null);
    }

    /**
     * Completes once the version differs from {@code seen}: at once when it already does. Every waiter of a version
     * gets the one shared future, so an idle wait woken only by its timer leaves nothing behind on it: callers only
     * wait on it ({@code get}, {@code anyOf}) and never complete or cancel it.
     */
    synchronized CompletableFuture<Void> after(long seen) {
        if (version != seen) return CompletableFuture.completedFuture(null);
        if (next == null) next = new CompletableFuture<>();
        return next;
    }
}
