package io.zmux;

import java.util.IdentityHashMap;
import java.util.Objects;

/** A reusable cancellation signal with removable registrations. Callbacks run outside its lock. */
public final class Cancellation implements AutoCloseable {
    /** A registered callback; closing it withdraws the callback if it has not run. */
    @FunctionalInterface public interface Registration extends AutoCloseable { @Override void close(); }
    /** Keyed by a fresh token per registration, so one callback registered twice is two registrations. */
    private final IdentityHashMap<Object, Runnable> listeners = new IdentityHashMap<>();
    private boolean cancelled;

    /** A signal not yet cancelled. */
    public Cancellation() {}

    /** Registers a nonblocking callback, or invokes it immediately when already cancelled. */
    public Registration onCancel(Runnable callback) {
        Objects.requireNonNull(callback);
        Object token = new Object();
        synchronized (this) {
            if (!cancelled) { listeners.put(token, callback); return () -> { synchronized (this) { listeners.remove(token); } }; }
        }
        callback.run(); return () -> {};
    }
    /** The code run by {@link #within}; it may close the registration early, as closing twice is harmless. */
    @FunctionalInterface public interface Body<T, X extends Exception> { T run(Registration registration) throws X; }

    /**
     * Runs body with the callback registered as by {@link #onCancel}, and withdraws it when body ends, however it ends.
     * What body throws propagates unchanged.
     */
    public <T, X extends Exception> T within(Runnable callback, Body<T, X> body) throws X {
        try (Registration registration = onCancel(callback)) {
            return body.run(registration);
        }
    }
    public synchronized boolean isCancelled() { return cancelled; }
    /** Cancels once; all callbacks are notified even when one throws. */
    public void cancel() { cancelNow().run(); }

    /**
     * Cancels now and returns the notification of the callbacks registered so far, for the caller to run where it
     * chooses. A registration closed after this call no longer withdraws its callback: the cancellation claimed it.
     */
    Runnable cancelNow() {
        Runnable[] pending;
        synchronized (this) {
            if (cancelled) return () -> {};
            cancelled = true; pending = listeners.values().toArray(new Runnable[0]); listeners.clear();
        }
        return () -> runCallbacks(pending);
    }

    private static void runCallbacks(Runnable[] pending) {
        Throwable failure = null;
        for (Runnable callback : pending) {
            try { callback.run(); }
            catch (RuntimeException | Error error) { if (failure == null) failure = error; else if (failure != error) failure.addSuppressed(error); }
        }
        if (failure instanceof RuntimeException error) throw error;
        if (failure instanceof Error error) throw error;
    }
    @Override public void close() { cancel(); }
}
