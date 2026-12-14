package io.zmux.internal.core;

/**
 * A wake-up target owned by one waiting party (an operation, a forwarder, a pipe writer).
 * The core queues it in the {@link Outbox} when the condition it waits for may have become
 * true; the driver calls {@link #wake} at the end of its round, after the core work of that
 * round. Queued at most once per round. A waiter is in at
 * most one {@link WaitList} at a time, so withdrawing it is O(1).
 */
public abstract class Waiter {
    // A retry detaches its intrusive wait links but retains its private
    // budget offer until the attempt has claimed it or chosen another wait.
    protected boolean retrying;
    private io.zmux.internal.memory.SharedMemory.Receive retryAccount;

    final void removeMemoryWait(io.zmux.internal.memory.SharedMemory.Receive account) {
        if (retrying) retryAccount = account;
        else account.withdraw(this);
    }

    protected final void finishMemoryRetry() {
        retrying = false;
        if (retryAccount != null) {
            retryAccount.withdraw(this);
            retryAccount = null;
        }
    }

    final void registeredAgain() { retryAccount = null; }

    /** Written only by {@link Outbox}. */
    boolean queued;
    /** Written only by {@link WaitList}. */
    Waiter prev, next;
    WaitList list;

    /** Delivers the wake-up on the session's loop; runs no application code and never re-enters the core. */
    public abstract void wake();

    /** A waiter that ignores wake-ups (tests and fire-and-forget registrations). */
    public static Waiter inert() {
        return new Waiter() {
            @Override public void wake() {}
        };
    }
}
