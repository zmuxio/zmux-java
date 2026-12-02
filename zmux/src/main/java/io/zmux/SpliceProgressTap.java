package io.zmux;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * One splice direction's completion accumulator (splice-hooks.md, Completion progress): the only
 * source of the direction's result fields {@code bytes} and {@code datagramBytes}, and the
 * optional progress observer fed from it.
 *
 * <p>Counting runs on the splice's context. A splice drives both directions from that one
 * context, so observer calls do not run there: each direction hands its snapshots, in order and
 * never coalesced, to its own ordered callback context (the one its events use), outside every
 * session lock. A direction whose observer falls behind stops advancing until it catches up, so
 * a blocked observer holds back its own direction only. Whether an observer is installed is fixed
 * at start; without one, counting is two field updates and a branch.
 */
final class SpliceProgressTap {
    /** Undelivered notifications at which the direction pauses. */
    static final int BACKLOG = 16;

    private final SpliceUnit.Direction direction;
    private final Consumer<SpliceProgress> observer;
    private final Executor delivery;
    private final Runnable resume;
    // The splice context's.
    private long bytes, datagramBytes;
    private boolean sealed;
    /** The observer side, shared with the delivery context. */
    private final Delivery shared = new Delivery();

    /** State the delivery context writes; the counting fields above stay the splice context's. */
    private static final class Delivery {
        final AtomicInteger backlog = new AtomicInteger();
        volatile boolean detached;
        volatile Error error;
        final CompletableFuture<Void> delivered = new CompletableFuture<>();
    }

    /** observer null: none; delivery runs observer calls in order; resume wakes the splice when a paused direction may go on. */
    SpliceProgressTap(SpliceUnit.Direction direction, Consumer<SpliceProgress> observer, Executor delivery, Runnable resume) {
        this.direction = direction;
        this.observer = observer;
        this.delivery = delivery;
        this.resume = resume;
        if (observer == null) shared.delivered.complete(null);
    }

    long bytes() { return bytes; }

    long datagramBytes() { return datagramBytes; }

    /** n reliable payload bytes the target accepted. */
    void bytes(long n) {
        if (n == 0 || sealed) return;
        bytes += n;
        if (observer != null) notify(false);
    }

    /** A datagram of n payload bytes completed. */
    void datagram(long n) {
        if (n == 0 || sealed) return;
        datagramBytes += n;
        if (observer != null) notify(false);
    }

    /** Whether the direction waits for its observer before advancing. */
    boolean backlogged() { return observer != null && shared.backlog.get() >= BACKLOG; }

    /** The direction's single terminal decision: the final notification, then the accumulator is sealed. */
    void finish() {
        if (sealed) return;
        sealed = true;
        if (observer != null) notify(true);
    }

    /** Completes once the final notification was delivered (or skipped) and every observer call returned. */
    CompletableFuture<Void> delivered() { return shared.delivered; }

    /** An {@link Error} the observer threw, rethrown to the splice's caller; null if none. */
    Error error() { return shared.error; }

    private void notify(boolean last) {
        var snapshot = new SpliceProgress(direction, bytes, datagramBytes, last);
        var state = shared;
        state.backlog.incrementAndGet();
        delivery.execute(() -> deliver(state, observer, resume, snapshot));
    }

    private static void deliver(Delivery state, Consumer<SpliceProgress> observer, Runnable resume, SpliceProgress snapshot) {
        try {
            if (!state.detached) observer.accept(snapshot);
        } catch (Throwable failure) {
            // Any failure detaches this direction's observer; forwarding goes on. An Error reaches the caller.
            state.detached = true;
            if (failure instanceof Error vm && state.error == null) state.error = vm;
        } finally {
            int left = state.backlog.decrementAndGet();
            if (snapshot.last()) state.delivered.complete(null);
            else if (left == BACKLOG - 1) resume.run();
        }
    }
}
