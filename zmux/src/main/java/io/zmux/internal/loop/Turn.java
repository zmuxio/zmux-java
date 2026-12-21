package io.zmux.internal.loop;

import io.zmux.internal.core.Waiter;
import java.io.Serial;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;

/**
 * FIFO ownership of one stream direction among the application threads and the completion
 * context that read (or write) it: the holder is the lane's only consumer (or producer), so
 * the lane's ring stays single-producer single-consumer. The loop never takes a turn.
 * Releasing passes the turn to the oldest waiting operation that is still live; an operation
 * that queues itself also tries to take the free turn, so a release never strands a waiter.
 */
abstract class Turn extends Waiter {
    /** A queued operation; granted the turn when {@link #take} returns true. */
    interface Waiting {
        /** Takes the passed turn: false when the operation was cancelled meanwhile. */
        boolean take();
    }

    /** Who holds the turn: {@link #FREE}, {@link #BLOCKING} or {@link #ASYNC}. */
    private static final AtomicIntegerFieldUpdater<Turn> HELD = AtomicIntegerFieldUpdater.newUpdater(Turn.class, "held");
    private volatile int held;
    private static final int FREE = 0, BLOCKING = 1, ASYNC = 2;
    // The uncontended case needs only a holder. Publish a permanent FIFO on first contention.
    private static final class Waiters extends java.util.concurrent.ConcurrentLinkedQueue<Waiting> {
        @Serial
        private static final long serialVersionUID = 1L;
    }
    private static final java.util.concurrent.atomic.AtomicReferenceFieldUpdater<Turn, Waiters> WAITERS =
            java.util.concurrent.atomic.AtomicReferenceFieldUpdater.newUpdater(Turn.class, Waiters.class, "queue");
    private volatile Waiters queue;

    private Waiters initialize() {
        WAITERS.compareAndSet(this, null, new Waiters());
        return queue;
    }

    /** What the direction's asynchronous operations are, for a refusal's message. */
    abstract String asyncOperations();

    /** Observes order without joining the FIFO. */
    boolean turnAvailable() {
        return held == FREE && (queue == null || queue.isEmpty());
    }

    private boolean enter(int kind) {
        if (held != FREE || !HELD.compareAndSet(this, FREE, kind)) return false;
        // Recheck after acquiring. A writer may have queued between the
        // previous holder's release and this CAS.
        if (queue == null || queue.isEmpty()) return true;
        releaseTurn();
        return false;
    }

    boolean tryEnter() { return enter(BLOCKING); }

    /**
     * {@link #tryEnter} for an asynchronous operation: its later steps run on the session's completion context.
     * The holder kind is set by the same CAS that takes the turn, so {@link #asyncAhead} never misses it.
     */
    boolean tryEnterAsync() {
        return enter(ASYNC);
    }

    /**
     * Whether an asynchronous operation holds the turn or queues ahead of the queued w: one w waits behind,
     * whose progress needs the session's completion context. Called after w is queued, so no operation can
     * later get ahead of w; the queue is scanned before the holder, and {@link #pass} sets the new holder's
     * kind before taking it off the queue, so an operation moving from the queue to the turn is always seen.
     */
    boolean asyncAhead(Waiting w) {
        for (Waiting q : queue) {
            if (q == w) break;
            if (q instanceof Operation<?>) return true;
        }
        return held == ASYNC;
    }

    /** Whether an asynchronous operation holds the turn or queues for it. */
    boolean asyncPending() {
        if (held == ASYNC) return true;
        if (queue == null) return false;
        for (Waiting q : queue) if (q instanceof Operation<?>) return true;
        return false;
    }

    /** Queues w behind earlier operations; w is granted the turn through {@link Waiting#take}. */
    void enqueue(Waiting w) {
        (queue == null ? initialize() : queue).add(w);
        pass();
    }

    /** Withdraws a cancelled operation that has not been granted the turn. */
    void remove(Waiting w) {
        if (queue != null) queue.remove(w);
    }

    /** Releases the turn and passes it on. */
    void releaseTurn() {
        held = FREE;
        pass();
    }

    private void pass() {
        if (queue == null) return;
        Waiting w;
        while ((w = queue.peek()) != null && HELD.compareAndSet(this, FREE, w instanceof Operation<?> ? ASYNC : BLOCKING)) {
            // w stays queued until it holds the turn; one withdrawn meanwhile is skipped.
            if (queue.remove(w) && w.take()) return;
            held = FREE;
        }
    }
}
