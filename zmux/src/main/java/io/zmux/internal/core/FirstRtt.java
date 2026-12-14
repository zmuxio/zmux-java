package io.zmux.internal.core;

import io.zmux.internal.util.Futures;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/** The first protocol RTT or terminal outcome, retained by attachment handles. */
public final class FirstRtt {
    private record Outcome(Throwable failure) {}

    private final ConcurrentLinkedQueue<Wait> waiting = new ConcurrentLinkedQueue<>();
    private final AtomicReference<Outcome> outcome;

    FirstRtt(Throwable initial) {
        outcome = new AtomicReference<>(initial == null ? null : new Outcome(initial));
    }

    void settle(Throwable cause) {
        if (!outcome.compareAndSet(null, new Outcome(cause))) return;
        Wait wait;
        while ((wait = waiting.poll()) != null) wait.dispatch(cause);
    }

    public CompletableFuture<Void> waitFor(Executor executor, Function<Throwable, Throwable> map) {
        Outcome settled = outcome.get();
        if (settled != null) return settled.failure == null ? CompletableFuture.completedFuture(null)
                : Futures.failed(map.apply(settled.failure));
        var wait = new Wait(executor, map);
        waiting.add(wait);
        // If settlement already drained the queue, this registration owns publication.
        settled = outcome.get();
        if (settled != null && waiting.remove(wait)) wait.dispatch(settled.failure);
        return wait;
    }

    private final class Wait extends CompletableFuture<Void> {
        private final Executor executor;
        private final Function<Throwable, Throwable> map;

        Wait(Executor executor, Function<Throwable, Throwable> map) {
            this.executor = executor;
            this.map = map;
        }

        void publish(Throwable cause) {
            if (cause == null) super.complete(null);
            else super.completeExceptionally(map.apply(cause));
        }

        void dispatch(Throwable cause) {
            executor.execute(() -> publish(cause));
        }

        private boolean withdraw() {
            return waiting.remove(this);
        }

        @Override public boolean cancel(boolean interrupt) {
            return withdraw() && super.cancel(interrupt);
        }

        @Override public boolean completeExceptionally(Throwable cause) {
            java.util.Objects.requireNonNull(cause);
            return withdraw() && super.completeExceptionally(cause);
        }

        @Override public boolean complete(Void value) {
            return withdraw() && super.complete(null);
        }
    }
}
